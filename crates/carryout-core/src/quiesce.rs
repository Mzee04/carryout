//! Before-capture DB/FS quiesce (and guaranteed after-capture unquiesce) hooks.

use crate::manifest::QuiesceRecord;
use crate::{CoreError, Result};
use std::future::Future;
use std::pin::Pin;
use std::time::{Duration, Instant};
use tokio::process::Command;

/// Result of executing a single quiesce or unquiesce command.
#[derive(Debug, Clone)]
pub struct HookExecResult {
    pub exit_code: i32,
    pub duration_ms: u64,
    pub stdout: String,
    pub stderr: String,
}

/// Abstract quiesce runner so both local shell commands and Virtax `Inside/Exec`
/// share the same pre/post lifecycle guarantees.
pub trait QuiesceRunner: Send + Sync {
    fn run_command<'a>(
        &'a self,
        command: &'a str,
        timeout: Duration,
    ) -> Pin<Box<dyn Future<Output = Result<HookExecResult>> + Send + 'a>>;
}

/// Local shell quiesce runner (executes via `sh -c`).
#[derive(Debug, Default, Clone, Copy)]
pub struct LocalShellQuiesce;

impl QuiesceRunner for LocalShellQuiesce {
    fn run_command<'a>(
        &'a self,
        command: &'a str,
        timeout: Duration,
    ) -> Pin<Box<dyn Future<Output = Result<HookExecResult>> + Send + 'a>> {
        Box::pin(async move {
            let start = Instant::now();
            let mut cmd = Command::new("sh");
            cmd.arg("-c")
                .arg(command)
                .stdin(std::process::Stdio::null())
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::piped())
                .kill_on_drop(true);
            #[cfg(unix)]
            cmd.process_group(0);
            let child = cmd.spawn().map_err(CoreError::Io)?;
            let pid = child.id();
            let Ok(result) = tokio::time::timeout(timeout, child.wait_with_output()).await else {
                #[cfg(unix)]
                if let Some(pid) = pid.and_then(|p| i32::try_from(p).ok()) {
                    // SAFETY: the child started its own process group with this id.
                    unsafe {
                        libc::kill(-pid, libc::SIGKILL);
                    }
                }
                #[cfg(not(unix))]
                let _ = pid;
                return Err(CoreError::QuiesceFailed(format!(
                    "command timed out after {}s: {command}",
                    timeout.as_secs()
                )));
            };
            let output = result.map_err(CoreError::Io)?;
            let duration_ms = start.elapsed().as_millis() as u64;
            let exit_code = output.status.code().unwrap_or(-1);
            let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
            let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
            Ok(HookExecResult {
                exit_code,
                duration_ms,
                stdout,
                stderr,
            })
        })
    }
}

/// Configuration for a quiesce hook pair around a capture operation.
#[derive(Debug, Clone)]
pub struct QuiesceConfig {
    pub pre_command: String,
    pub post_command: Option<String>,
    pub timeout: Duration,
}

async fn wait_for_interrupt() {
    #[cfg(unix)]
    {
        let mut term =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            () = async {
                if let Some(term) = term.as_mut() {
                    term.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

/// Run `pre_command`, execute `capture`, and ALWAYS run `post_command` (if set)
/// even when `capture` fails so frozen filesystems/databases are never left locked.
/// SIGINT and SIGTERM also run the unquiesce hook before returning.
pub async fn with_quiesce<R, T, F, Fut>(
    runner: &R,
    cfg: &QuiesceConfig,
    capture: F,
) -> Result<(T, QuiesceRecord)>
where
    R: QuiesceRunner,
    F: FnOnce() -> Fut,
    Fut: Future<Output = Result<T>>,
{
    let pre_outcome = tokio::select! {
        res = runner.run_command(&cfg.pre_command, cfg.timeout) => res,
        () = wait_for_interrupt() => Err(CoreError::Interrupted(
            "received SIGINT or SIGTERM during quiesce".to_owned(),
        )),
    };
    let pre = match pre_outcome {
        Ok(pre) if pre.exit_code == 0 => pre,
        other => {
            let e = match other {
                Ok(pre) => CoreError::QuiesceFailed(format!(
                    "pre-capture hook exited with {}: {}",
                    pre.exit_code,
                    pre.stderr.trim()
                )),
                Err(e) => e,
            };
            // The pre-hook may have frozen something before failing.
            if let Some(post_cmd) = &cfg.post_command {
                let cleanup = match runner.run_command(post_cmd, cfg.timeout).await {
                    Ok(r) if r.exit_code == 0 => None,
                    Ok(r) => Some(format!("exited with {}: {}", r.exit_code, r.stderr.trim())),
                    Err(err) => Some(err.to_string()),
                };
                if let Some(cleanup) = cleanup {
                    return Err(CoreError::QuiesceFailed(format!(
                        "{e}; post-capture unquiesce also failed: {cleanup}"
                    )));
                }
            }
            return Err(e);
        }
    };

    let capture_res = tokio::select! {
        res = capture() => res,
        () = wait_for_interrupt() => Err(CoreError::Interrupted(
            "received SIGINT or SIGTERM during capture/backup".to_owned(),
        )),
    };

    let post_res = match &cfg.post_command {
        Some(post_cmd) => Some(runner.run_command(post_cmd, cfg.timeout).await),
        None => None,
    };

    let captured = match capture_res {
        Ok(c) => c,
        Err(e) => {
            let post_failure = match &post_res {
                Some(Ok(r)) if r.exit_code != 0 => {
                    Some(format!("exited with {}: {}", r.exit_code, r.stderr.trim()))
                }
                Some(Err(err)) => Some(err.to_string()),
                _ => None,
            };
            if let Some(post_failure) = post_failure {
                return Err(CoreError::QuiesceFailed(format!(
                    "{e}; post-capture unquiesce also failed: {post_failure}"
                )));
            }
            return Err(e);
        }
    };

    let (post_exit_code, post_duration_ms) = match post_res {
        Some(Ok(r)) => {
            if r.exit_code != 0 {
                return Err(CoreError::QuiesceFailed(format!(
                    "post-capture unquiesce hook exited with {}: {}",
                    r.exit_code,
                    r.stderr.trim()
                )));
            }
            (Some(r.exit_code), Some(r.duration_ms))
        }
        Some(Err(e)) => return Err(e),
        None => (None, None),
    };

    let record = QuiesceRecord {
        pre_command: cfg.pre_command.clone(),
        post_command: cfg.post_command.clone(),
        pre_exit_code: pre.exit_code,
        post_exit_code,
        pre_duration_ms: pre.duration_ms,
        post_duration_ms,
        pre_stdout_excerpt: excerpt(&pre.stdout, 256),
        pre_stderr_excerpt: excerpt(&pre.stderr, 256),
    };

    Ok((captured, record))
}

fn excerpt(s: &str, max_chars: usize) -> String {
    let trimmed = s.trim();
    if trimmed.chars().count() <= max_chars {
        trimmed.to_owned()
    } else {
        let mut out: String = trimmed.chars().take(max_chars).collect();
        out.push('…');
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[tokio::test]
    async fn unquiesce_always_runs_even_if_capture_fails() {
        let dir = tempdir().unwrap();
        let marker = dir.path().join("unquiesced.txt");
        let cfg = QuiesceConfig {
            pre_command: "echo quiesced".to_owned(),
            post_command: Some(format!("echo ok > {}", marker.display())),
            timeout: Duration::from_secs(10),
        };
        let res: Result<()> = with_quiesce(&LocalShellQuiesce, &cfg, || async {
            Err::<(), CoreError>(CoreError::InvalidArgument(
                "simulated capture failure".to_owned(),
            ))
        })
        .await
        .map(|_| ());

        assert!(res.is_err());
        assert!(
            marker.exists(),
            "post-capture unquiesce hook must run on failure"
        );
    }
}
