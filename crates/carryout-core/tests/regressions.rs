use carryout_core::manifest::{ExtentEntry, validate_manifest};
use carryout_core::server::RestoreHttpServer;
use carryout_core::sparse::create_synthetic_sparse_image;
use carryout_core::store::{BackupOptions, RepoStore};
use std::fs;
use std::sync::{Arc, Barrier};
use std::thread;
use tempfile::tempdir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

fn payload(len: usize, seed: u8) -> Vec<u8> {
    (0..len).map(|i| seed.wrapping_add(i as u8)).collect()
}

#[test]
fn restore_by_duplicate_name_uses_newest_snapshot() {
    let tmp = tempdir().unwrap();
    let store = RepoStore::open(tmp.path().join("repo")).unwrap();
    let first = tmp.path().join("a.raw");
    let second = tmp.path().join("b.raw");
    fs::write(&first, b"first-image-bytes").unwrap();
    fs::write(&second, b"second-image-bytes").unwrap();
    store
        .backup_file(
            &first,
            BackupOptions {
                name: "web-prod-daily".to_owned(),
                ..Default::default()
            },
        )
        .unwrap();
    std::thread::sleep(std::time::Duration::from_millis(5));
    let newest = store
        .backup_file(
            &second,
            BackupOptions {
                name: "web-prod-daily".to_owned(),
                ..Default::default()
            },
        )
        .unwrap();
    let loaded = store.load_manifest("web-prod-daily").unwrap();
    assert_eq!(loaded.id, newest.id);
    let out = tmp.path().join("restored.raw");
    store.restore_to_file("web-prod-daily", &out, true).unwrap();
    assert_eq!(fs::read(&out).unwrap(), b"second-image-bytes");
}

#[test]
fn damaged_chunk_is_rewritten_and_later_backup_restores() {
    let tmp = tempdir().unwrap();
    let store = RepoStore::open(tmp.path().join("repo")).unwrap();
    let img = tmp.path().join("disk.raw");
    let data = payload(128 * 1024, 9);
    create_synthetic_sparse_image(&img, 256 * 1024, &[(0, &data)]).unwrap();
    let first = store.backup_file(&img, BackupOptions::default()).unwrap();
    let hash = first
        .entries
        .iter()
        .find_map(|e| match e {
            ExtentEntry::Chunk { blake3, .. } => Some(blake3.clone()),
            ExtentEntry::Hole { .. } => None,
        })
        .unwrap();
    fs::write(
        store.chunk_path(&hash),
        carryout_core::chunker::compress_chunk(b"tampered", 1).unwrap(),
    )
    .unwrap();
    assert!(store.verify_snapshot(&first.id).is_err());

    let second = store
        .backup_file(
            &img,
            BackupOptions {
                name: "repaired".to_owned(),
                ..Default::default()
            },
        )
        .unwrap();
    store.verify_snapshot(&second.id).unwrap();
    let out = tmp.path().join("out.raw");
    store.restore_to_file(&second.id, &out, true).unwrap();
}

#[test]
fn concurrent_backups_reuse_only_verified_chunks() {
    let tmp = tempdir().unwrap();
    let repo = tmp.path().join("repo");
    RepoStore::open(&repo).unwrap();
    let img = tmp.path().join("disk.raw");
    let data = payload(256 * 1024, 3);
    create_synthetic_sparse_image(&img, 512 * 1024, &[(0, &data)]).unwrap();

    let barrier = Arc::new(Barrier::new(4));
    let mut joins = Vec::new();
    for i in 0..4 {
        let repo = repo.clone();
        let img = img.clone();
        let barrier = Arc::clone(&barrier);
        joins.push(thread::spawn(move || {
            let store = RepoStore::open(&repo).unwrap();
            barrier.wait();
            store
                .backup_file(
                    &img,
                    BackupOptions {
                        name: format!("c{i}"),
                        ..Default::default()
                    },
                )
                .unwrap()
        }));
    }
    let snaps: Vec<_> = joins.into_iter().map(|j| j.join().unwrap()).collect();
    let store = RepoStore::open_existing(&repo).unwrap();
    for snap in snaps {
        store.verify_snapshot(&snap.id).unwrap();
        store
            .restore_to_file(
                &snap.id,
                &tmp.path().join(format!("out-{}.raw", snap.name)),
                true,
            )
            .unwrap();
    }
}

#[test]
fn manifests_are_zstd_and_legacy_json_still_loads() {
    let tmp = tempdir().unwrap();
    let store = RepoStore::open(tmp.path().join("repo")).unwrap();
    let img = tmp.path().join("disk.raw");
    fs::write(&img, b"manifest-bytes").unwrap();
    let snap = store.backup_file(&img, BackupOptions::default()).unwrap();
    assert!(store.manifest_zst_path(&snap.id).exists());
    assert!(!store.manifest_path(&snap.id).exists());

    let legacy = store.manifest_path("snp_legacy");
    let mut old = snap.clone();
    old.id = "snp_legacy".to_owned();
    old.name = "legacy".to_owned();
    fs::write(&legacy, serde_json::to_vec_pretty(&old).unwrap()).unwrap();
    let loaded = store.load_manifest("legacy").unwrap();
    assert_eq!(loaded.id, "snp_legacy");
}

#[test]
fn unchanged_backup_reports_no_new_data_ratio() {
    let tmp = tempdir().unwrap();
    let store = RepoStore::open(tmp.path().join("repo")).unwrap();
    let img = tmp.path().join("disk.raw");
    fs::write(&img, vec![9u8; 128 * 1024]).unwrap();
    store.backup_file(&img, BackupOptions::default()).unwrap();
    let again = store
        .backup_file(
            &img,
            BackupOptions {
                name: "again".to_owned(),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(again.stats.new_raw_bytes, 0);
    assert_eq!(again.stats.dedupe_ratio, 1.0);
}

#[test]
fn damaged_manifest_is_skipped_and_named() {
    let tmp = tempdir().unwrap();
    let store = RepoStore::open(tmp.path().join("repo")).unwrap();
    let img = tmp.path().join("disk.raw");
    fs::write(&img, b"good-bytes").unwrap();
    let snap = store.backup_file(&img, BackupOptions::default()).unwrap();
    let bad = store.manifest_path("snp_damaged");
    fs::write(&bad, b"{not-json").unwrap();

    let listed = store.list_snapshots().unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].id, snap.id);
    store.load_manifest(&snap.name).unwrap();
}

#[test]
fn validate_manifest_rejects_unknown_version_and_bad_extents() {
    let tmp = tempdir().unwrap();
    let store = RepoStore::open(tmp.path().join("repo")).unwrap();
    let img = tmp.path().join("disk.raw");
    fs::write(&img, vec![7u8; 64 * 1024]).unwrap();
    let mut snap = store.backup_file(&img, BackupOptions::default()).unwrap();
    validate_manifest(&snap).unwrap();

    snap.version = 99;
    let err = validate_manifest(&snap).unwrap_err().to_string();
    assert!(err.contains("version 99"), "{err}");

    snap.version = 1;
    snap.entries = vec![ExtentEntry::Hole { offset: 0, len: 0 }];
    assert!(validate_manifest(&snap).is_err());

    snap.entries = vec![
        ExtentEntry::Hole {
            offset: 10,
            len: 10,
        },
        ExtentEntry::Hole { offset: 0, len: 10 },
    ];
    snap.logical_size = 20;
    assert!(validate_manifest(&snap).is_err());
}

#[tokio::test]
async fn idle_unauthenticated_connections_do_not_block_download() {
    let tmp = tempdir().unwrap();
    let store = RepoStore::open(tmp.path().join("repo")).unwrap();
    let img = tmp.path().join("disk.raw");
    fs::write(&img, b"restore-me").unwrap();
    let snap = store.backup_file(&img, BackupOptions::default()).unwrap();
    let server = RestoreHttpServer::start(
        store,
        &snap.id,
        "127.0.0.1:0".parse().unwrap(),
        Some("tok".to_owned()),
    )
    .await
    .unwrap();

    let mut idle = Vec::new();
    for _ in 0..32 {
        idle.push(TcpStream::connect(server.local_addr()).await.unwrap());
    }

    let mut authed = TcpStream::connect(server.local_addr()).await.unwrap();
    authed
        .write_all(
            format!(
                "GET /disks/{}.raw HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer tok\r\n\r\n",
                snap.id
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    let mut resp = Vec::new();
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        authed.read_to_end(&mut resp),
    )
    .await
    .expect("authenticated download blocked by idle connections")
    .unwrap();
    let text = String::from_utf8_lossy(&resp);
    assert!(text.starts_with("HTTP/1.1 200 OK"), "{text}");
    assert!(text.contains("restore-me"));

    server.shutdown().await;
}
