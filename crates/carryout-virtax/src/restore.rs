//! Cross-cluster streaming restore into Virtax via `Disks::from_url`.
//!
//! Virtax workers fetch `from-url` images **only from public addresses** (never
//! loopback or RFC1918 private IPs). Therefore `advertise_base_url` must be a
//! public HTTP/HTTPS base URL that routes to `bind_addr` (for example a public
//! IP, reverse proxy, or Virtax public port/host).

use crate::{Result, VirtaxError};
use carryout_core::server::RestoreHttpServer;
use carryout_core::store::RepoStore;
use std::net::SocketAddr;
use std::time::Instant;
use virtax::{Client, Disk, DiskState};

/// Outcome of streaming a Carryout snapshot into a new Virtax disk via `from-url`.
#[derive(Debug, Clone)]
pub struct VirtaxRestoreOutcome {
    pub disk: Disk,
    pub snapshot_id: String,
    pub advertised_url: String,
    pub bytes_streamed: u64,
    pub duration_ms: u64,
}

/// Start an embedded streaming HTTP/1.1 restore server for `snapshot_id`, ask
/// the target Virtax cluster to create a disk via `client.disks().from_url(...)`,
/// wait until the disk reaches `DiskState::Ready`, and shut down the server.
pub async fn restore_snapshot_to_virtax(
    client: &Client,
    store: RepoStore,
    snapshot_id: &str,
    disk_name: &str,
    bind_addr: SocketAddr,
    advertise_base_url: &str,
    one_time_token: Option<String>,
) -> Result<VirtaxRestoreOutcome> {
    validate_public_advertise_url(advertise_base_url)?;

    let server = RestoreHttpServer::start(store, snapshot_id, bind_addr, one_time_token).await?;
    let advertised_url = server.url_with_base(advertise_base_url);
    let started = Instant::now();

    let disk_res = client
        .disks()
        .from_url(&advertised_url)
        .name(disk_name)
        .label("carryout.snapshot", snapshot_id)
        .wait()
        .await;

    let bytes_streamed = server.bytes_served();
    server.shutdown().await;

    let disk = disk_res?;
    if let DiskState::Failed { why } = &disk.state {
        return Err(VirtaxError::RestoreFailed(format!(
            "target cluster failed to create disk {} from URL: {why}",
            disk.id
        )));
    }

    Ok(VirtaxRestoreOutcome {
        disk,
        snapshot_id: snapshot_id.to_owned(),
        advertised_url,
        bytes_streamed,
        duration_ms: started.elapsed().as_millis().max(1) as u64,
    })
}

/// Reject obviously private/loopback URLs before calling Virtax, since Virtax
/// workers refuse non-public `from-url` targets.
pub fn validate_public_advertise_url(base_url: &str) -> Result<()> {
    let lower = base_url.trim().to_ascii_lowercase();
    if !(lower.starts_with("http://") || lower.starts_with("https://")) {
        return Err(VirtaxError::Config(format!(
            "advertise URL must start with http:// or https://, got '{base_url}'"
        )));
    }
    let host_port = lower
        .trim_start_matches("http://")
        .trim_start_matches("https://")
        .split('/')
        .next()
        .unwrap_or("");
    let host = host_port.split(':').next().unwrap_or("");
    if host == "localhost"
        || host == "127.0.0.1"
        || host == "0.0.0.0"
        || host.starts_with("10.")
        || host.starts_with("192.168.")
    {
        return Err(VirtaxError::Config(format!(
            "Virtax workers refuse private/loopback from-url targets ('{host}'); pass a public --advertise-url"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_private_advertise_urls() {
        assert!(validate_public_advertise_url("http://127.0.0.1:8080").is_err());
        assert!(validate_public_advertise_url("http://10.0.0.5:8080").is_err());
        assert!(validate_public_advertise_url("http://192.168.1.10:8080").is_err());
        assert!(validate_public_advertise_url("https://restore.example.com").is_ok());
    }
}
