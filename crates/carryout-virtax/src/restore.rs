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
    let manifest = store.load_manifest(snapshot_id)?;
    {
        let store = store.clone();
        let id = manifest.id.clone();
        tokio::task::spawn_blocking(move || store.verify_snapshot(&id))
            .await
            .map_err(|e| {
                VirtaxError::RestoreFailed(format!("snapshot verification task failed: {e}"))
            })??;
    }

    let server = RestoreHttpServer::start(store, &manifest.id, bind_addr, one_time_token).await?;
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
    match &disk.state {
        DiskState::Ready => {}
        DiskState::Failed { why } => {
            return Err(VirtaxError::RestoreFailed(format!(
                "target cluster failed to create disk {} from URL: {why}",
                disk.id
            )));
        }
        DiskState::Making { waiting } => {
            return Err(VirtaxError::RestoreFailed(format!(
                "target cluster disk {} is not ready{}",
                disk.id,
                waiting
                    .as_ref()
                    .map_or_else(String::new, |w| format!(": {w}"))
            )));
        }
    }
    if let Some(why) = disk
        .doubtful
        .clone()
        .or_else(|| disk.lost.as_ref().map(|n| format!("lost on worker {n:?}")))
    {
        return Err(VirtaxError::RestoreFailed(format!(
            "target cluster disk {} cannot be trusted: {why}",
            disk.id
        )));
    }
    let expected = manifest.logical_size.next_multiple_of(512);
    if u64::from(disk.size) != expected {
        return Err(VirtaxError::RestoreFailed(format!(
            "target cluster disk {} has {} bytes, expected {expected}",
            disk.id,
            u64::from(disk.size)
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
    use std::net::IpAddr;

    let lower = base_url.to_ascii_lowercase();
    let invalid =
        |why: &str| VirtaxError::Config(format!("invalid advertise URL '{base_url}': {why}"));
    let rest = lower
        .strip_prefix("http://")
        .or_else(|| lower.strip_prefix("https://"))
        .ok_or_else(|| invalid("must start with http:// or https://"))?;
    if lower
        .chars()
        .any(|c| c.is_whitespace() || c.is_control() || matches!(c, '?' | '#' | '@' | '\\'))
    {
        return Err(invalid(
            "use a base URL without whitespace, credentials, query, or fragment",
        ));
    }
    let authority = rest.split('/').next().unwrap_or("");
    let (host, port) = if let Some(v6) = authority.strip_prefix('[') {
        let (host, tail) = v6
            .split_once(']')
            .ok_or_else(|| invalid("unterminated IPv6 address"))?;
        let port = if tail.is_empty() {
            None
        } else {
            Some(
                tail.strip_prefix(':')
                    .ok_or_else(|| invalid("invalid IPv6 port"))?,
            )
        };
        if host.parse::<std::net::Ipv6Addr>().is_err() {
            return Err(invalid("invalid IPv6 address"));
        }
        (host, port)
    } else {
        match authority.split_once(':') {
            Some((h, p)) => (h, Some(p)),
            None => (authority, None),
        }
    };
    if host.is_empty() {
        return Err(invalid("missing host"));
    }
    if let Some(port) = port
        && port.parse::<u16>().map_or(true, |p| p == 0)
    {
        return Err(invalid("invalid port"));
    }
    let host = host.trim_end_matches('.');
    let private = match host.parse::<IpAddr>() {
        Ok(IpAddr::V4(ip)) => {
            let [a, b, _, _] = ip.octets();
            ip.is_private()
                || ip.is_loopback()
                || ip.is_link_local()
                || ip.is_unspecified()
                || ip.is_broadcast()
                || ip.is_multicast()
                || a == 0
                || (a == 100 && (64..128).contains(&b))
        }
        Ok(IpAddr::V6(ip)) => {
            ip.is_loopback()
                || ip.is_unspecified()
                || ip.is_multicast()
                || ip.is_unique_local()
                || ip.is_unicast_link_local()
                || ip.to_ipv4_mapped().is_some()
        }
        Err(_) => host == "localhost" || host.ends_with(".localhost"),
    };
    if private {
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

    #[test]
    fn rejects_other_nonpublic_and_malformed_advertise_urls() {
        for url in [
            "http://[::1]:8080",
            "http://[fd00::1]",
            "http://172.16.0.1:8080",
            "http://127.0.0.2",
            "http://169.254.169.254",
            "http://100.64.0.1",
            "http://box.localhost",
            "http://",
            "https://restore.example.com?x=1",
            "https://user@restore.example.com",
            "https://restore.example.com:99999",
        ] {
            assert!(validate_public_advertise_url(url).is_err(), "{url}");
        }
        for url in [
            "http://8.8.8.8:8080",
            "http://172.32.0.1",
            "https://[2606:4700::1111]:443/restore",
        ] {
            assert!(validate_public_advertise_url(url).is_ok(), "{url}");
        }
    }
}
