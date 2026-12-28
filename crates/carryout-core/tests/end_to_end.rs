use carryout_core::chunker::ChunkConfig;
use carryout_core::quiesce::{LocalShellQuiesce, QuiesceConfig, with_quiesce};
use carryout_core::server::{RestoreHttpServer, download_http_stream};
use carryout_core::sparse::{create_synthetic_sparse_image, hash_file_blake3};
use carryout_core::store::{BackupOptions, RepoStore};
use std::time::Duration;
use tempfile::tempdir;

fn deterministic_data(len: usize, seed: u64) -> Vec<u8> {
    let mut out = vec![0u8; len];
    let mut s = seed;
    for chunk in out.chunks_mut(8) {
        s = s.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
        let bytes = s.to_le_bytes();
        let n = chunk.len();
        chunk.copy_from_slice(&bytes[..n]);
    }
    out
}

#[tokio::test]
async fn cross_fork_dedupe_quiesce_and_streaming_http_restore() {
    let tmp = tempdir().unwrap();
    let store = RepoStore::open(tmp.path().join("repo")).unwrap();

    // Create a 32 MiB sparse base disk with 4 MiB of data across two extents.
    let size = 32 * 1024 * 1024;
    let base_a = deterministic_data(2 * 1024 * 1024, 1);
    let base_b = deterministic_data(2 * 1024 * 1024, 2);
    let base_path = tmp.path().join("base.raw");
    create_synthetic_sparse_image(
        &base_path,
        size,
        &[(0, &base_a), (16 * 1024 * 1024, &base_b)],
    )
    .unwrap();

    // Fork 1 shares all 4 MiB of base data plus 512 KiB of new writes.
    let fork1_delta = deterministic_data(512 * 1024, 99);
    let fork1_path = tmp.path().join("fork1.raw");
    create_synthetic_sparse_image(
        &fork1_path,
        size,
        &[
            (0, &base_a),
            (16 * 1024 * 1024, &base_b),
            (24 * 1024 * 1024, &fork1_delta),
        ],
    )
    .unwrap();

    // Run base backup wrapped in a real pre/post quiesce hook.
    let qcfg = QuiesceConfig {
        pre_command: "echo pre-quiesce-ok".to_owned(),
        post_command: Some("echo post-unquiesce-ok".to_owned()),
        timeout: Duration::from_secs(10),
    };
    let (base_snap, qrec) = with_quiesce(&LocalShellQuiesce, &qcfg, || async {
        store.backup_file(
            &base_path,
            BackupOptions {
                name: "base-point".to_owned(),
                chunk_config: ChunkConfig::default(),
                ..Default::default()
            },
        )
    })
    .await
    .unwrap();
    assert_eq!(qrec.pre_exit_code, 0);
    assert_eq!(qrec.post_exit_code, Some(0));
    assert!(base_snap.stats.hole_bytes >= 24 * 1024 * 1024);

    // Back up fork1 and verify cross-fork deduplication.
    let fork_snap = store
        .backup_file(
            &fork1_path,
            BackupOptions {
                name: "fork-1".to_owned(),
                parent_snapshot: Some(base_snap.id.clone()),
                chunk_config: ChunkConfig::default(),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(
        fork_snap.stats.deduped_raw_bytes >= 3 * 1024 * 1024,
        "expected >= 3 MiB deduped across fork, got {}",
        fork_snap.stats.deduped_raw_bytes
    );

    // Verify snapshot integrity in store.
    let report = store.verify_snapshot(&fork_snap.id).unwrap();
    assert!(report.ok);

    // Direct sparse local restore + full BLAKE3 check.
    let local_restored = tmp.path().join("restored-local.raw");
    store
        .restore_to_file(&fork_snap.id, &local_restored, true)
        .unwrap();
    assert_eq!(
        hash_file_blake3(&local_restored).unwrap(),
        hash_file_blake3(&fork1_path).unwrap()
    );

    // Streaming HTTP/1.1 restore (as Virtax disk from-url consumes it) + BLAKE3 check.
    let server = RestoreHttpServer::start(
        store.clone(),
        &fork_snap.id,
        "127.0.0.1:0".parse().unwrap(),
        Some("secret-token".to_owned()),
    )
    .await
    .unwrap();

    let http_restored = tmp.path().join("restored-http.raw");
    let req_path = format!("/disks/{}.raw?token=secret-token", fork_snap.id);
    let (bytes, hash) = download_http_stream(server.local_addr(), &req_path, &http_restored)
        .await
        .unwrap();
    assert_eq!(bytes, size);
    assert_eq!(hash, fork_snap.image_blake3);
    assert_eq!(server.bytes_served(), size);
    assert_eq!(server.requests_completed(), 1);

    server.shutdown().await;
}

#[tokio::test]
async fn http_server_supports_head_range_and_rejects_bad_token() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    let tmp = tempdir().unwrap();
    let store = RepoStore::open(tmp.path().join("repo")).unwrap();
    let img = tmp.path().join("small.raw");
    let data = deterministic_data(256 * 1024, 777);
    create_synthetic_sparse_image(&img, 1024 * 1024, &[(512 * 1024, &data)]).unwrap();
    let snap = store.backup_file(&img, BackupOptions::default()).unwrap();

    let server = RestoreHttpServer::start(
        store.clone(),
        &snap.id,
        "127.0.0.1:0".parse().unwrap(),
        Some("tok123".to_owned()),
    )
    .await
    .unwrap();

    // 1. Missing token -> 401 Unauthorized
    let mut s1 = TcpStream::connect(server.local_addr()).await.unwrap();
    s1.write_all(
        format!(
            "GET /disks/{}.raw HTTP/1.1\r\nHost: localhost\r\n\r\n",
            snap.id
        )
        .as_bytes(),
    )
    .await
    .unwrap();
    let mut resp1 = String::new();
    s1.read_to_string(&mut resp1).await.unwrap();
    assert!(
        resp1.starts_with("HTTP/1.1 401 Unauthorized"),
        "got: {resp1}"
    );

    // 2. HEAD with valid token -> 200 OK with Content-Length: 1048576
    let mut s2 = TcpStream::connect(server.local_addr()).await.unwrap();
    s2.write_all(
        format!(
            "HEAD /disks/{}.raw?token=tok123 HTTP/1.1\r\nHost: localhost\r\n\r\n",
            snap.id
        )
        .as_bytes(),
    )
    .await
    .unwrap();
    let mut resp2 = String::new();
    s2.read_to_string(&mut resp2).await.unwrap();
    assert!(resp2.starts_with("HTTP/1.1 200 OK"), "got: {resp2}");
    assert!(resp2.contains("Content-Length: 1048576"));

    // 3. Range request across hole->data boundary -> 206 Partial Content
    let mut s3 = TcpStream::connect(server.local_addr()).await.unwrap();
    let range_start = 512 * 1024 - 16;
    let range_end = 512 * 1024 + 15; // 32 bytes: 16 zeros + first 16 bytes of data
    s3.write_all(
        format!(
            "GET /disks/{}.raw?token=tok123 HTTP/1.1\r\nHost: localhost\r\nRange: bytes={range_start}-{range_end}\r\n\r\n",
            snap.id
        )
        .as_bytes(),
    )
    .await
    .unwrap();
    let mut raw_resp = Vec::new();
    s3.read_to_end(&mut raw_resp).await.unwrap();
    let split = raw_resp.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    let head = String::from_utf8_lossy(&raw_resp[..split]);
    let body = &raw_resp[split + 4..];
    assert!(
        head.starts_with("HTTP/1.1 206 Partial Content"),
        "got: {head}"
    );
    assert_eq!(body.len(), 32);
    assert_eq!(&body[..16], &[0u8; 16]);
    assert_eq!(&body[16..], &data[..16]);

    server.shutdown().await;
}

#[test]
fn verify_detects_corrupted_chunk() {
    let tmp = tempdir().unwrap();
    let store = RepoStore::open(tmp.path().join("repo")).unwrap();
    let img = tmp.path().join("corrupt.raw");
    let data = deterministic_data(256 * 1024, 42);
    create_synthetic_sparse_image(&img, 1024 * 1024, &[(0, &data)]).unwrap();
    let snap = store.backup_file(&img, BackupOptions::default()).unwrap();

    // Flip a byte inside the first chunk file's compressed payload by replacing it with valid zstd of wrong bytes.
    let first_hash = snap
        .entries
        .iter()
        .find_map(|e| match e {
            carryout_core::manifest::ExtentEntry::Chunk { blake3, .. } => Some(blake3.clone()),
            carryout_core::manifest::ExtentEntry::Hole { .. } => None,
        })
        .unwrap();
    let bad = carryout_core::chunker::compress_chunk(b"tampered bytes", 1).unwrap();
    std::fs::write(store.chunk_path(&first_hash), bad).unwrap();

    let err = store.verify_snapshot(&snap.id).unwrap_err();
    assert!(
        err.to_string().contains("hash mismatch"),
        "expected chunk hash mismatch error, got: {err}"
    );
}
