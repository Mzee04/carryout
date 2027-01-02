//! Streaming HTTP/1.1 restore server for Virtax `disk from-url`.
//!
//! Serves a snapshot's raw disk image byte-for-byte directly from compressed
//! content-addressed chunks and zero-filled sparse holes without materializing
//! a temporary image file on disk. Supports `HEAD`, `GET`, `Content-Length`,
//! `Accept-Ranges: bytes`, single `Range: bytes=start-end`, and bearer/query token auth.

use crate::manifest::{ExtentEntry, SnapshotManifest};
use crate::store::RepoStore;
use crate::{CoreError, Result};
use std::fmt::Write as _;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;

const ZERO_STREAM_BUF: usize = 64 * 1024;

/// Live metrics for a running `RestoreHttpServer`.
#[derive(Debug, Default)]
pub struct ServerStats {
    pub bytes_served: AtomicU64,
    pub requests_completed: AtomicU64,
}

/// Handle to a background streaming HTTP/1.1 restore server.
pub struct RestoreHttpServer {
    local_addr: SocketAddr,
    path: String,
    token: Option<String>,
    stats: Arc<ServerStats>,
    shutdown_tx: Option<oneshot::Sender<()>>,
    join_handle: Option<tokio::task::JoinHandle<()>>,
}

impl RestoreHttpServer {
    /// Start streaming `snapshot_id` from `store` on `bind_addr` (e.g. `127.0.0.1:0` or `0.0.0.0:8080`).
    pub async fn start(
        store: RepoStore,
        snapshot_id: &str,
        bind_addr: SocketAddr,
        token: Option<String>,
    ) -> Result<Self> {
        let manifest = store.load_manifest(snapshot_id)?;
        crate::manifest::validate_manifest(&manifest)?;
        let manifest = Arc::new(manifest);
        let listener = TcpListener::bind(bind_addr)
            .await
            .map_err(|e| CoreError::Server(format!("bind {bind_addr}: {e}")))?;
        let local_addr = listener
            .local_addr()
            .map_err(|e| CoreError::Server(format!("local_addr: {e}")))?;

        let path = format!("/disks/{}.raw", manifest.id);
        let stats = Arc::new(ServerStats::default());
        let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();

        let expected_path = path.clone();
        let expected_token = token.clone();
        let task_stats = Arc::clone(&stats);
        let store = Arc::new(store);

        let join_handle = tokio::spawn(async move {
            // Dropping the JoinSet aborts every connection still serving data.
            let mut connections = tokio::task::JoinSet::new();
            loop {
                tokio::select! {
                    _ = &mut shutdown_rx => break,
                    Some(_) = connections.join_next(), if !connections.is_empty() => {}
                    accept_res = listener.accept() => {
                        match accept_res {
                            Ok((stream, _peer)) => {
                                if connections.len() >= 256 {
                                    drop(stream);
                                    continue;
                                }
                                let store = Arc::clone(&store);
                                let manifest = Arc::clone(&manifest);
                                let expected_path = expected_path.clone();
                                let expected_token = expected_token.clone();
                                let task_stats = Arc::clone(&task_stats);
                                connections.spawn(async move {
                                    let _ = handle_connection(
                                        stream,
                                        store,
                                        manifest,
                                        &expected_path,
                                        expected_token.as_deref(),
                                        task_stats,
                                    ).await;
                                });
                            }
                            Err(_) => {
                                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                            }
                        }
                    }
                }
            }
            connections.shutdown().await;
        });

        Ok(Self {
            local_addr,
            path,
            token,
            stats,
            shutdown_tx: Some(shutdown_tx),
            join_handle: Some(join_handle),
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Build the local HTTP URL for this server.
    pub fn local_url(&self) -> String {
        self.url_with_base(&format!("http://{}", self.local_addr))
    }

    /// Build an advertised URL given an external base (e.g. `https://restore.example.com`).
    pub fn url_with_base(&self, base: &str) -> String {
        let base = base.trim_end_matches('/');
        match &self.token {
            Some(tok) => format!("{base}{}?token={tok}", self.path),
            None => format!("{base}{}", self.path),
        }
    }

    pub fn bytes_served(&self) -> u64 {
        self.stats.bytes_served.load(Ordering::Relaxed)
    }

    pub fn requests_completed(&self) -> u64 {
        self.stats.requests_completed.load(Ordering::Relaxed)
    }

    /// Gracefully stop accepting new connections and wait for the listener task.
    pub async fn shutdown(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(h) = self.join_handle.take() {
            let _ = h.await;
        }
    }
}

const MAX_REQUEST_HEADER_BYTES: usize = 16 * 1024;
const HEADER_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);
const WRITE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);
const REQUEST_DEADLINE: std::time::Duration = std::time::Duration::from_secs(300);
const UNAUTH_HEADER_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);

struct HttpRequest {
    method: String,
    target: String,
    range: Option<String>,
    auth: Option<String>,
}

async fn read_header_line(
    reader: &mut BufReader<TcpStream>,
    remaining: &mut usize,
) -> std::io::Result<Vec<u8>> {
    use tokio::io::AsyncReadExt;
    let mut line = Vec::new();
    let limit = (*remaining + 1) as u64;
    let n = reader.take(limit).read_until(b'\n', &mut line).await?;
    if n > *remaining {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "request header too large",
        ));
    }
    *remaining -= n;
    Ok(line)
}

async fn read_request(reader: &mut BufReader<TcpStream>) -> Option<std::io::Result<HttpRequest>> {
    async fn inner(reader: &mut BufReader<TcpStream>) -> std::io::Result<Option<HttpRequest>> {
        let bad = || std::io::Error::new(std::io::ErrorKind::InvalidData, "invalid request");
        let mut remaining = MAX_REQUEST_HEADER_BYTES;
        let first = read_header_line(reader, &mut remaining).await?;
        if first.is_empty() {
            return Ok(None);
        }
        let first = String::from_utf8(first).map_err(|_| bad())?;
        let mut parts = first.split_whitespace();
        let method = parts.next().unwrap_or("").to_owned();
        let target = parts.next().unwrap_or("").to_owned();
        let mut range = None;
        let mut auth = None;
        loop {
            let line = read_header_line(reader, &mut remaining).await?;
            if line.is_empty() || line == b"\r\n" || line == b"\n" {
                break;
            }
            let line = String::from_utf8(line).map_err(|_| bad())?;
            if let Some((k, v)) = line.split_once(':') {
                if k.eq_ignore_ascii_case("range") {
                    range = Some(v.trim().to_owned());
                } else if k.eq_ignore_ascii_case("authorization") {
                    auth = Some(v.trim().to_owned());
                }
            }
        }
        Ok(Some(HttpRequest {
            method,
            target,
            range,
            auth,
        }))
    }
    match inner(reader).await {
        Ok(None) => None,
        Ok(Some(r)) => Some(Ok(r)),
        Err(e) => Some(Err(e)),
    }
}

async fn handle_connection(
    stream: TcpStream,
    store: Arc<RepoStore>,
    manifest: Arc<SnapshotManifest>,
    expected_path: &str,
    expected_token: Option<&str>,
    stats: Arc<ServerStats>,
) -> std::io::Result<()> {
    let deadline = tokio::time::Instant::now() + REQUEST_DEADLINE;
    let mut reader = BufReader::new(stream);
    let header_timeout = if expected_token.is_some() {
        UNAUTH_HEADER_TIMEOUT
    } else {
        HEADER_TIMEOUT
    };
    let request = tokio::time::timeout(header_timeout, read_request(&mut reader))
        .await
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "request header timeout"))?;
    let mut stream = reader.into_inner();
    let Some(request) = request else {
        return Ok(());
    };
    let request = match request {
        Ok(r) => r,
        Err(e) if e.kind() == std::io::ErrorKind::InvalidData => {
            write_simple_error(
                &mut stream,
                "400 Bad Request",
                "bad or oversized request header",
            )
            .await?;
            return Ok(());
        }
        Err(e) => return Err(e),
    };
    let (method, raw_target, range_header, auth_header) = (
        request.method.as_str(),
        request.target.as_str(),
        request.range.as_ref(),
        request.auth.as_ref(),
    );

    if method != "GET" && method != "HEAD" {
        write_simple_error(&mut stream, "405 Method Not Allowed", "method not allowed").await?;
        return Ok(());
    }

    let (target_path, query) = match raw_target.split_once('?') {
        Some((p, q)) => (p, Some(q)),
        None => (raw_target, None),
    };

    if target_path != expected_path {
        write_simple_error(&mut stream, "404 Not Found", "not found").await?;
        return Ok(());
    }

    if let Some(tok) = expected_token {
        let bearer_ok = auth_header
            .map(String::as_str)
            .and_then(|h| h.strip_prefix("Bearer "))
            .is_some_and(|v| v == tok);
        // Query tokens remain supported because Virtax disk from-url can only fetch a URL.
        let query_ok = query
            .and_then(|q| q.split('&').find_map(|kv| kv.strip_prefix("token=")))
            .is_some_and(|v| v == tok);
        if !bearer_ok && !query_ok {
            write_timed(
                &mut stream,
                b"HTTP/1.1 401 Unauthorized\r\nContent-Type: text/plain\r\nContent-Length: 13\r\nConnection: close\r\n\r\nunauthorized\n",
            )
            .await?;
            return Ok(());
        }
    }

    let total_size = manifest.logical_size;
    let (status_line, start, end_exclusive) = match range_header.map(String::as_str) {
        Some(hdr) => {
            if let Some((s, e)) = parse_byte_range(hdr, total_size) {
                ("HTTP/1.1 206 Partial Content", s, e)
            } else {
                let resp = format!(
                    "HTTP/1.1 416 Range Not Satisfiable\r\nContent-Range: bytes */{total_size}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                );
                write_timed(&mut stream, resp.as_bytes()).await?;
                flush_timed(&mut stream).await?;
                return Ok(());
            }
        }
        None => ("HTTP/1.1 200 OK", 0, total_size),
    };

    let content_len = end_exclusive - start;
    let mut headers = format!(
        "{status_line}\r\nContent-Type: application/octet-stream\r\nAccept-Ranges: bytes\r\nContent-Length: {content_len}\r\nX-Carryout-Snapshot: {}\r\nX-Carryout-Image-Blake3: {}\r\nConnection: close\r\n",
        manifest.id, manifest.image_blake3
    );
    if status_line.contains("206") {
        let end_inclusive = end_exclusive.saturating_sub(1);
        let _ = write!(
            headers,
            "Content-Range: bytes {start}-{end_inclusive}/{total_size}\r\n"
        );
    }
    headers.push_str("\r\n");
    write_timed(&mut stream, headers.as_bytes()).await?;

    if method == "HEAD" {
        flush_timed(&mut stream).await?;
        stats.requests_completed.fetch_add(1, Ordering::Relaxed);
        return Ok(());
    }

    let zero_buf = vec![0u8; ZERO_STREAM_BUF];
    for entry in &manifest.entries {
        let (entry_start, entry_len) = match entry {
            ExtentEntry::Hole { offset, len } | ExtentEntry::Chunk { offset, len, .. } => {
                (*offset, *len)
            }
        };
        if tokio::time::Instant::now() >= deadline {
            return Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "restore request deadline exceeded",
            ));
        }
        let Some(entry_end) = entry_start.checked_add(entry_len) else {
            return Err(std::io::Error::other("manifest extent offset overflow"));
        };
        if entry_end <= start || entry_start >= end_exclusive {
            continue;
        }

        let slice_start = start.max(entry_start);
        let slice_end = end_exclusive.min(entry_end);
        let slice_len = slice_end - slice_start;
        let inner_offset = (slice_start - entry_start) as usize;

        match entry {
            ExtentEntry::Hole { .. } => {
                let mut rem = slice_len;
                while rem > 0 {
                    let n = (rem as usize).min(zero_buf.len());
                    write_timed(&mut stream, &zero_buf[..n]).await?;
                    stats.bytes_served.fetch_add(n as u64, Ordering::Relaxed);
                    rem -= n as u64;
                }
            }
            ExtentEntry::Chunk { blake3, .. } => {
                let store_clone = Arc::clone(&store);
                let hash = blake3.clone();
                let raw = tokio::task::spawn_blocking(move || store_clone.read_chunk(&hash))
                    .await
                    .map_err(|e| std::io::Error::other(e.to_string()))?
                    .map_err(|e| std::io::Error::other(e.to_string()))?;
                if raw.len() as u64 != entry_len {
                    return Err(std::io::Error::other(format!(
                        "chunk length {} does not match manifest length {entry_len}",
                        raw.len()
                    )));
                }
                let end = inner_offset.saturating_add(slice_len as usize);
                let Some(slice) = raw.get(inner_offset..end) else {
                    return Err(std::io::Error::other(
                        "chunk slice is outside decompressed data",
                    ));
                };
                write_timed(&mut stream, slice).await?;
                stats.bytes_served.fetch_add(slice_len, Ordering::Relaxed);
            }
        }
    }

    flush_timed(&mut stream).await?;
    stats.requests_completed.fetch_add(1, Ordering::Relaxed);
    Ok(())
}

async fn write_timed(stream: &mut TcpStream, buf: &[u8]) -> std::io::Result<()> {
    tokio::time::timeout(WRITE_TIMEOUT, stream.write_all(buf))
        .await
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "response write timeout"))?
}

async fn flush_timed(stream: &mut TcpStream) -> std::io::Result<()> {
    tokio::time::timeout(WRITE_TIMEOUT, stream.flush())
        .await
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "response flush timeout"))?
}

async fn write_simple_error(
    stream: &mut TcpStream,
    status: &str,
    msg: &str,
) -> std::io::Result<()> {
    let body = format!("{msg}\n");
    let resp = format!(
        "HTTP/1.1 {status}\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    write_timed(stream, resp.as_bytes()).await?;
    flush_timed(stream).await
}

fn parse_byte_range(header: &str, total_size: u64) -> Option<(u64, u64)> {
    let spec = header.strip_prefix("bytes=")?;
    let (s, e) = spec.split_once('-')?;
    if total_size == 0 {
        return None;
    }
    if s.is_empty() {
        let suffix: u64 = e.parse().ok()?;
        if suffix == 0 {
            return None;
        }
        let start = total_size.saturating_sub(suffix);
        Some((start, total_size))
    } else {
        let start: u64 = s.parse().ok()?;
        if start >= total_size {
            return None;
        }
        let end_inclusive = if e.is_empty() {
            total_size - 1
        } else {
            e.parse::<u64>().ok()?.min(total_size - 1)
        };
        if end_inclusive < start {
            return None;
        }
        Some((start, end_inclusive + 1))
    }
}

/// Minimal HTTP/1.1 streaming client to pull a disk image from a `RestoreHttpServer`
/// straight into a destination file while computing its BLAKE3 hash (used in local
/// restore verification and integration tests).
pub async fn download_http_stream(
    addr: SocketAddr,
    path_and_query: &str,
    dest: &std::path::Path,
) -> Result<(u64, String)> {
    let mut stream = TcpStream::connect(addr).await?;
    let req = format!("GET {path_and_query} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
    stream.write_all(req.as_bytes()).await?;
    stream.flush().await?;

    let mut reader = BufReader::new(stream);
    let mut status = String::new();
    reader.read_line(&mut status).await?;
    if !status.contains("200 OK") {
        return Err(CoreError::Server(format!(
            "unexpected HTTP status: {}",
            status.trim()
        )));
    }
    loop {
        let mut line = String::new();
        let n = reader.read_line(&mut line).await?;
        if n == 0 || line == "\r\n" || line == "\n" {
            break;
        }
    }

    if let Some(parent) = dest.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)?;
    }
    let mut file = std::fs::File::create(dest)?;
    let mut hasher = blake3::Hasher::new();
    let mut total = 0u64;
    let mut buf = vec![0u8; 64 * 1024];

    loop {
        let n = tokio::io::AsyncReadExt::read(&mut reader, &mut buf).await?;
        if n == 0 {
            break;
        }
        std::io::Write::write_all(&mut file, &buf[..n])?;
        hasher.update(&buf[..n]);
        total += n as u64;
    }
    file.sync_all()?;

    Ok((total, hasher.finalize().to_hex().to_string()))
}
