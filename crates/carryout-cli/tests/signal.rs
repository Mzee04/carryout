#![cfg(unix)]

use std::fs;
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};
use tempfile::tempdir;

#[test]
fn sigint_during_backup_still_runs_unquiesce() {
    let tmp = tempdir().unwrap();
    let image = tmp.path().join("disk.raw");
    let repo = tmp.path().join("repo");
    let frozen = tmp.path().join("frozen");
    let thawed = tmp.path().join("thawed");
    fs::write(&image, vec![3u8; 8 * 1024 * 1024]).unwrap();

    let pre = format!("touch '{}'; sleep 8", frozen.display());
    let post = format!("touch '{}'", thawed.display());
    let mut child = Command::new(env!("CARGO_BIN_EXE_carryout"))
        .args([
            "backup",
            "--repo",
            repo.to_str().unwrap(),
            "--image",
            image.to_str().unwrap(),
            "--pre-quiesce",
            &pre,
            "--post-quiesce",
            &post,
            "--quiesce-timeout-secs",
            "30",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();

    let start = Instant::now();
    while !frozen.exists() {
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "pre-hook did not run"
        );
        thread::sleep(Duration::from_millis(20));
    }
    let _ = Command::new("kill")
        .args(["-INT", &child.id().to_string()])
        .status();
    let status = child.wait().unwrap();
    assert!(!status.success());
    let wait_thaw = Instant::now();
    while !thawed.exists() {
        assert!(
            wait_thaw.elapsed() < Duration::from_secs(5),
            "unquiesce hook did not run after SIGINT"
        );
        thread::sleep(Duration::from_millis(20));
    }
}
