//! Quiesce-and-capture workflow for Virtax machines and points.
//!
//! 1. Optionally runs a before-capture DB/FS quiesce hook inside the running `oci`
//!    machine via Virtax `Inside/Exec` (`MachineHandle::exec`).
//! 2. Captures an atomic Virtax Point (`MachineHandle::capture`), freezing memory
//!    and every attached disk at the exact same instant.
//! 3. Immediately runs the after-capture unquiesce hook (guaranteed even if capture
//!    errors) so the guest resumes normal I/O without waiting for offsite upload.
//! 4. Waits for the Point to reach `PointState::Ready` in the pool and extracts
//!    full `VirtaxPointMetadata` for each frozen disk.

use crate::{Result, VirtaxError};
use carryout_core::CoreError;
use carryout_core::manifest::{QuiesceRecord, VirtaxPointMetadata};
use carryout_core::quiesce::{HookExecResult, QuiesceConfig, QuiesceRunner, with_quiesce};
use std::future::Future;
use std::pin::Pin;
use std::time::{Duration, Instant};
use tokio_stream::StreamExt;
use virtax::{Client, Ended, Exec, MachineId, Point, PointState, Written};

/// Quiesce runner that executes commands inside a running Virtax `oci` machine
/// via `MachineHandle::exec`.
pub struct VirtaxExecQuiesce {
    client: Client,
    machine_id: MachineId,
}

impl VirtaxExecQuiesce {
    pub fn new(client: Client, machine_id: MachineId) -> Self {
        Self { client, machine_id }
    }
}

impl QuiesceRunner for VirtaxExecQuiesce {
    fn run_command<'a>(
        &'a self,
        command: &'a str,
        timeout: Duration,
    ) -> Pin<Box<dyn Future<Output = carryout_core::Result<HookExecResult>> + Send + 'a>> {
        Box::pin(async move {
            let started = Instant::now();
            // Virtax Exec timeouts require whole seconds.
            let whole_secs = Duration::from_secs(timeout.as_secs().max(1));
            let exec = Exec::new(["sh", "-c", command]).timeout(whole_secs);
            let machine = self.client.machine(&self.machine_id);
            let run = async {
                let mut stream = machine
                    .exec(exec, tokio_stream::empty())
                    .await
                    .map_err(|e| CoreError::QuiesceFailed(format!("virtax exec failed: {e}")))?;

                let mut stdout = Vec::new();
                let mut stderr = Vec::new();
                let mut exit_code = -1i32;

                while let Some(item) = stream.next().await {
                    let written = item.map_err(|e| {
                        CoreError::QuiesceFailed(format!("virtax exec stream error: {e}"))
                    })?;
                    match written {
                        Written::Output(bytes) => stdout.extend_from_slice(&bytes),
                        Written::Errors(bytes) => stderr.extend_from_slice(&bytes),
                        Written::Exited(Ended::Code(code)) => exit_code = code,
                        Written::Exited(Ended::Signal(sig)) => {
                            stderr.extend_from_slice(format!("killed by signal {sig}").as_bytes());
                            exit_code = 128;
                        }
                        _ => {}
                    }
                }
                Ok::<_, CoreError>((stdout, stderr, exit_code))
            };

            let (stdout, stderr, exit_code) =
                tokio::time::timeout(timeout, run).await.map_err(|_| {
                    CoreError::QuiesceFailed(format!(
                        "virtax exec timed out after {}s: {command}",
                        timeout.as_secs()
                    ))
                })??;

            Ok(HookExecResult {
                exit_code,
                duration_ms: started.elapsed().as_millis() as u64,
                stdout: String::from_utf8_lossy(&stdout).into_owned(),
                stderr: String::from_utf8_lossy(&stderr).into_owned(),
            })
        })
    }
}

/// Captured Virtax point and its optional quiesce record.
#[derive(Debug, Clone)]
pub struct CapturedPoint {
    pub point: Point,
    pub quiesce: Option<QuiesceRecord>,
}

/// Capture an atomic Virtax point of `machine_id`, optionally wrapped in a
/// before-capture quiesce / after-capture unquiesce hook via `Inside/Exec`,
/// then wait for the point to become ready in the pool.
pub async fn capture_machine_point(
    client: &Client,
    machine_id: &MachineId,
    point_name: &str,
    quiesce: Option<&QuiesceConfig>,
) -> Result<CapturedPoint> {
    let (point_handle_id, quiesce_record) = if let Some(qcfg) = quiesce {
        let runner = VirtaxExecQuiesce::new(client.clone(), machine_id.clone());
        let name_owned = point_name.to_owned();
        let captured_id = std::sync::Arc::new(std::sync::Mutex::new(None::<virtax::PointId>));
        let captured_id_for_hook = std::sync::Arc::clone(&captured_id);
        let (pt, rec) = with_quiesce(&runner, qcfg, || async {
            let pt = client
                .machine(machine_id)
                .capture()
                .name(name_owned)
                .await
                .map_err(|e| CoreError::QuiesceFailed(format!("point capture failed: {e}")))?;
            *captured_id_for_hook.lock().expect("point id lock") = Some(pt.id.clone());
            Ok(pt)
        })
        .await
        .map_err(|e| {
            let point = captured_id.lock().ok().and_then(|g| g.clone());
            VirtaxError::CaptureFailed(capture_error_with_point(
                &e.to_string(),
                point.as_ref().map(ToString::to_string).as_deref(),
            ))
        })?;
        (pt.id, Some(rec))
    } else {
        let pt = client
            .machine(machine_id)
            .capture()
            .name(point_name)
            .await?;
        (pt.id, None)
    };

    let ready = client.point(&point_handle_id).ready().await.map_err(|e| {
        VirtaxError::CaptureFailed(format!(
            "waiting for point {point_handle_id} (the point was created and is retained): {e}"
        ))
    })?;
    check_point(&ready)?;

    Ok(CapturedPoint {
        point: ready,
        quiesce: quiesce_record,
    })
}

fn check_point(point: &Point) -> Result<()> {
    match &point.state {
        PointState::Ready => {}
        PointState::Failed { why } => {
            return Err(VirtaxError::CaptureFailed(format!(
                "point {} failed to reach ready state: {why}",
                point.id
            )));
        }
        PointState::Keeping => {
            return Err(VirtaxError::CaptureFailed(format!(
                "point {} is not ready",
                point.id
            )));
        }
    }
    if let Some(why) = &point.doubtful {
        return Err(VirtaxError::CaptureFailed(format!(
            "point {} is doubtful: {why}",
            point.id
        )));
    }
    Ok(())
}

/// Load a previously captured point without taking a new one.
pub async fn existing_point(client: &Client, point_id: &virtax::PointId) -> Result<Point> {
    let point = client.point(point_id).ready().await?;
    check_point(&point)?;
    Ok(point)
}

/// Check that an exported image has the same size as the frozen Virtax disk.
/// Matching sizes do not prove that the contents are identical.
pub async fn check_disk_size(
    client: &Client,
    point: &Point,
    meta: &VirtaxPointMetadata,
    image_size: u64,
) -> Result<()> {
    let pd = point
        .disks
        .iter()
        .find(|d| d.name == meta.disk_block_name)
        .ok_or_else(|| VirtaxError::Config("selected disk is missing from point".to_owned()))?;
    let disk = client.disks().get(&pd.disk).await?;
    if let Some(why) = disk
        .doubtful
        .clone()
        .or_else(|| disk.lost.as_ref().map(|n| format!("lost on worker {n:?}")))
    {
        return Err(VirtaxError::CaptureFailed(format!(
            "disk {} cannot be trusted: {why}",
            disk.id
        )));
    }
    let expected = u64::from(disk.size);
    if expected != image_size {
        return Err(VirtaxError::Config(format!(
            "image is {image_size} bytes, but Virtax disk {} ('{}') of point {} is {expected} bytes; point is retained",
            disk.id, meta.disk_block_name, point.id
        )));
    }
    Ok(())
}

/// Extract `VirtaxPointMetadata` for a specific block name (defaulting to the
/// first disk, typically `boot`) from a ready Virtax `Point`.
pub fn point_disk_metadata(point: &Point, block_name: Option<&str>) -> Result<VirtaxPointMetadata> {
    let pd = match block_name {
        Some(name) => point.disks.iter().find(|d| d.name == name).ok_or_else(|| {
            VirtaxError::Config(format!("point {} has no disk named '{name}'", point.id))
        })?,
        None => point.disks.first().ok_or_else(|| {
            VirtaxError::Config(format!("point {} has no attached disks", point.id))
        })?,
    };

    Ok(VirtaxPointMetadata {
        point_id: point.id.to_string(),
        machine_id: point.of.to_string(),
        point_name: point.name.clone(),
        machine_kind: format!("{:?}", point.shape.kind),
        cpus: point.shape.cpus,
        memory_bytes: u64::from(point.shape.memory),
        disk_block_name: pd.name.clone(),
        frozen_disk_id: pd.disk.to_string(),
        labels: point.labels.clone(),
        tags: point.tags.clone(),
    })
}

/// Format a capture/unquiesce failure so a created point is named.
pub fn capture_error_with_point(err: &str, point_id: Option<&str>) -> String {
    match point_id {
        Some(id) => format!("{err}; Virtax point {id} was created and is retained"),
        None => err.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::capture_error_with_point;

    #[test]
    fn unquiesce_failure_names_created_point() {
        let msg =
            capture_error_with_point("post-capture unquiesce hook exited with 7", Some("pnt_abc"));
        assert!(msg.contains("pnt_abc"), "{msg}");
    }
}
