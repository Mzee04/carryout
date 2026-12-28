use carryout_core::store::{BackupOptions, RepoStore};
use std::fs;
use tempfile::tempdir;

fn files(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut out = Vec::new();
    for e in fs::read_dir(dir).unwrap() {
        let p = e.unwrap().path();
        if p.is_dir() {
            out.extend(files(&p));
        } else {
            out.push(p);
        }
    }
    out
}

#[test]
fn restore_never_overwrites_or_leaves_partial_output() {
    let tmp = tempdir().unwrap();
    let repo = tmp.path().join("repo");
    let store = RepoStore::open(&repo).unwrap();
    let image = tmp.path().join("disk.raw");
    fs::write(&image, vec![42u8; 128 * 1024]).unwrap();
    let snap = store.backup_file(&image, BackupOptions::default()).unwrap();

    let dest = tmp.path().join("dest.raw");
    fs::write(&dest, b"keep me").unwrap();
    assert!(store.restore_to_file(&snap.id, &dest, true).is_err());
    assert_eq!(fs::read(&dest).unwrap(), b"keep me");

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            fs::metadata(&repo).unwrap().permissions().mode() & 0o777,
            0o700
        );
        for f in files(&repo) {
            assert_eq!(
                fs::metadata(&f).unwrap().permissions().mode() & 0o777,
                0o600,
                "{}",
                f.display()
            );
        }
    }

    for f in files(&repo.join("chunks")) {
        fs::write(
            f,
            carryout_core::chunker::compress_chunk(b"wrong", 3).unwrap(),
        )
        .unwrap();
    }
    let out_dir = tmp.path().join("out");
    assert!(
        store
            .restore_to_file(&snap.id, &out_dir.join("failed.raw"), true)
            .is_err()
    );
    assert_eq!(fs::read_dir(out_dir).unwrap().count(), 0);
}

#[test]
fn rejects_non_image_inputs_and_invalid_compression() {
    let tmp = tempdir().unwrap();
    let store = RepoStore::open(tmp.path().join("repo")).unwrap();
    assert!(
        store
            .backup_file(tmp.path(), BackupOptions::default())
            .is_err()
    );
    let image = tmp.path().join("disk.raw");
    fs::write(&image, b"data").unwrap();
    let mut opts = BackupOptions::default();
    opts.chunk_config.zstd_level = 0;
    assert!(store.backup_file(&image, opts).is_err());
    assert_eq!(store.list_snapshots().unwrap().len(), 0);
}

async fn request(addr: std::net::SocketAddr, req: &[u8]) -> Vec<u8> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
    s.write_all(req).await.unwrap();
    let mut out = Vec::new();
    let _ = s.read_to_end(&mut out).await;
    out
}

#[tokio::test]
async fn http_headers_are_valid_and_shutdown_closes_connections() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let tmp = tempdir().unwrap();
    let store = RepoStore::open(tmp.path().join("repo")).unwrap();
    let image = tmp.path().join("disk.raw");
    fs::write(&image, b"0123456789").unwrap();
    let snap = store.backup_file(&image, BackupOptions::default()).unwrap();
    let server = carryout_core::server::RestoreHttpServer::start(
        store,
        &snap.id,
        "127.0.0.1:0".parse().unwrap(),
        None,
    )
    .await
    .unwrap();

    for (method, extra, status) in [
        ("GET", "", "HTTP/1.1 200 OK"),
        ("HEAD", "", "HTTP/1.1 200 OK"),
        (
            "GET",
            "Range: bytes=2-4\r\n",
            "HTTP/1.1 206 Partial Content",
        ),
    ] {
        let req = format!(
            "{method} /disks/{}.raw HTTP/1.1\r\nHost: localhost\r\n{extra}\r\n",
            snap.id
        );
        let raw = request(server.local_addr(), req.as_bytes()).await;
        let text = String::from_utf8(raw).unwrap();
        let (head, _) = text.split_once("\r\n\r\n").unwrap();
        let mut lines = head.split("\r\n");
        assert_eq!(lines.next(), Some(status));
        let mut length = None;
        for line in lines {
            let (name, value) = line.split_once(": ").unwrap();
            assert!(
                !name.is_empty() && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
            );
            if name == "Content-Length" {
                length = Some(value.to_owned());
            }
        }
        let expected = if extra.is_empty() { "10" } else { "3" };
        assert_eq!(length.as_deref(), Some(expected));
    }

    let huge = format!("GET /{} HTTP/1.1\r\n\r\n", "a".repeat(32 * 1024));
    let raw = request(server.local_addr(), huge.as_bytes()).await;
    assert!(
        raw.is_empty() || raw.starts_with(b"HTTP/1.1 400"),
        "unexpected response to oversized request"
    );

    let mut idle = tokio::net::TcpStream::connect(server.local_addr())
        .await
        .unwrap();
    idle.write_all(b"GET ").await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    server.shutdown().await;
    let mut b = [0u8; 1];
    let read = tokio::time::timeout(std::time::Duration::from_secs(2), idle.read(&mut b))
        .await
        .expect("connection stayed open after shutdown");
    assert!(matches!(read, Ok(0) | Err(_)));
}
