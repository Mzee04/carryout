use std::fs;
use std::process::{Command, Output};
use tempfile::tempdir;

fn run(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_carryout"))
        .args(args)
        .env_remove("VIRTAX_API")
        .env_remove("VIRTAX_API_KEY")
        .output()
        .unwrap()
}

fn ok(o: &Output) {
    assert!(
        o.status.success(),
        "stdout: {}\nstderr: {}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    );
}

fn err(o: &Output) -> String {
    assert!(!o.status.success(), "command unexpectedly succeeded");
    String::from_utf8_lossy(&o.stderr).into_owned()
}

#[cfg(unix)]
#[test]
fn local_backup_reads_image_while_quiesced() {
    let tmp = tempdir().unwrap();
    let image = tmp.path().join("disk.raw");
    let repo = tmp.path().join("repo");
    let restored = tmp.path().join("restored.raw");
    fs::write(&image, b"running").unwrap();
    let (i, r, o) = (
        image.to_str().unwrap(),
        repo.to_str().unwrap(),
        restored.to_str().unwrap(),
    );
    let pre = format!("printf quiesced > '{i}'");
    let post = format!("printf resumed! > '{i}'");
    ok(&run(&[
        "backup",
        "--repo",
        r,
        "--image",
        i,
        "--name",
        "s",
        "--pre-quiesce",
        &pre,
        "--post-quiesce",
        &post,
        "--json",
    ]));
    assert_eq!(fs::read(&image).unwrap(), b"resumed!");
    ok(&run(&[
        "restore",
        "--repo",
        r,
        "--snapshot",
        "s",
        "--output",
        o,
    ]));
    assert_eq!(fs::read(&restored).unwrap(), b"quiesced");

    let listing: serde_json::Value =
        serde_json::from_slice(&run(&["list", "--repo", r, "--json"]).stdout).unwrap();
    assert_eq!(listing["snapshots"][0]["quiesce"]["post_exit_code"], 0);

    // A failed post-hook must not leave a snapshot that looks successful.
    let failed = run(&[
        "backup",
        "--repo",
        r,
        "--image",
        i,
        "--name",
        "bad",
        "--pre-quiesce",
        "true",
        "--post-quiesce",
        "exit 7",
    ]);
    assert!(err(&failed).contains("post-capture unquiesce hook exited with 7"));
    let listing: serde_json::Value =
        serde_json::from_slice(&run(&["list", "--repo", r, "--json"]).stdout).unwrap();
    assert_eq!(listing["snapshots"].as_array().unwrap().len(), 1);

    // A partially failed pre-hook still gets an unquiesce attempt.
    let marker = tmp.path().join("unquiesced");
    let post = format!("touch '{}'", marker.display());
    err(&run(&[
        "backup",
        "--repo",
        r,
        "--image",
        i,
        "--pre-quiesce",
        "exit 3",
        "--post-quiesce",
        &post,
    ]));
    assert!(marker.exists());

    err(&run(&[
        "backup",
        "--repo",
        r,
        "--image",
        i,
        "--post-quiesce",
        "true",
    ]));
}

#[cfg(unix)]
#[test]
fn timed_out_local_hook_is_stopped_and_unquiesced() {
    let tmp = tempdir().unwrap();
    let image = tmp.path().join("disk.raw");
    let repo = tmp.path().join("repo");
    let late = tmp.path().join("late");
    let after = tmp.path().join("after");
    fs::write(&image, b"data").unwrap();
    let pre = format!("(sleep 2; touch '{}') & wait", late.display());
    let post = format!("touch '{}'", after.display());
    let started = std::time::Instant::now();
    let out = run(&[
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
        "1",
    ]);
    assert!(err(&out).contains("timed out"));
    assert!(started.elapsed() < std::time::Duration::from_secs(5));
    assert!(after.exists());
    std::thread::sleep(std::time::Duration::from_millis(1300));
    assert!(!late.exists(), "timed-out hook child kept running");
}

#[test]
fn virtax_commands_report_missing_credentials() {
    let tmp = tempdir().unwrap();
    let image = tmp.path().join("disk.raw");
    let repo = tmp.path().join("repo");
    fs::write(&image, b"data").unwrap();
    let i = image.to_str().unwrap();
    let r = repo.to_str().unwrap();

    let backup = [
        "backup",
        "--repo",
        r,
        "--image",
        i,
        "--virtax-machine",
        "mch_0123456789abcdef",
    ];
    assert!(err(&run(&backup)).contains("VIRTAX_API environment variable"));

    let no_key = Command::new(env!("CARGO_BIN_EXE_carryout"))
        .args(backup)
        .env("VIRTAX_API", "https://127.0.0.1:9")
        .env_remove("VIRTAX_API_KEY")
        .output()
        .unwrap();
    assert!(err(&no_key).contains("VIRTAX_API_KEY environment variable"));

    let empty_key = Command::new(env!("CARGO_BIN_EXE_carryout"))
        .args(["capture", "--virtax-machine", "mch_0123456789abcdef"])
        .env("VIRTAX_API", "https://127.0.0.1:9")
        .env("VIRTAX_API_KEY", "")
        .output()
        .unwrap();
    assert!(err(&empty_key).contains("VIRTAX_API_KEY environment variable"));

    let existing = run(&[
        "backup",
        "--repo",
        r,
        "--image",
        i,
        "--virtax-point",
        "pnt_0123456789abcdef",
    ]);
    assert!(err(&existing).contains("VIRTAX_API environment variable"));
    let export = run(&[
        "export",
        "--virtax-point",
        "pnt_0123456789abcdef",
        "--output",
        tmp.path().join("exported.raw").to_str().unwrap(),
    ]);
    assert!(err(&export).contains("VIRTAX_API environment variable"));
    assert!(
        !repo.exists(),
        "failed credential check must not create a repository"
    );

    ok(&run(&[
        "backup", "--repo", r, "--image", i, "--name", "local",
    ]));
    let again = run(&["backup", "--repo", r, "--image", i, "--name", "local-again"]);
    ok(&again);
    let summary = String::from_utf8_lossy(&again.stdout);
    assert!(
        summary.contains("no new data"),
        "unchanged backup summary: {summary}"
    );
    let restore = run(&[
        "restore",
        "--repo",
        r,
        "--snapshot",
        "local",
        "--virtax-disk-name",
        "restored",
        "--advertise-url",
        "https://restore.example.com",
    ]);
    assert!(err(&restore).contains("VIRTAX_API environment variable"));
}

#[test]
fn rejects_conflicting_options_and_invalid_benchmark_sizes() {
    let tmp = tempdir().unwrap();
    let image = tmp.path().join("disk.raw");
    let repo = tmp.path().join("repo");
    let out = tmp.path().join("out.raw");
    fs::write(&image, b"data").unwrap();
    let r = repo.to_str().unwrap();
    err(&run(&[
        "backup",
        "--repo",
        r,
        "--image",
        image.to_str().unwrap(),
        "--parent",
        "missing",
    ]));
    ok(&run(&[
        "backup",
        "--repo",
        r,
        "--image",
        image.to_str().unwrap(),
        "--name",
        "s",
    ]));
    let e = err(&run(&[
        "restore",
        "--repo",
        r,
        "--snapshot",
        "s",
        "--output",
        out.to_str().unwrap(),
        "--serve",
        "127.0.0.1:0",
    ]));
    assert!(e.contains("choose only one"), "{e}");
    assert!(!out.exists());

    let missing = tmp.path().join("typo");
    err(&run(&["list", "--repo", missing.to_str().unwrap()]));
    assert!(!missing.exists());

    assert!(err(&run(&["demo", "--size-mib", "0"])).contains("at least 8"));
    assert!(
        err(&run(&[
            "bench",
            "--size-mib",
            "8",
            "--data-mib",
            "6",
            "--delta-mib",
            "1"
        ]))
        .contains("without overlapping")
    );
    let demo = run(&["demo", "--size-mib", "8", "--json"]);
    ok(&demo);
    let v: serde_json::Value = serde_json::from_slice(&demo.stdout).unwrap();
    assert_eq!(v["mode"], "local-synthetic");
    assert_eq!(v["byte_for_byte_blake3_match"], true);
}
