//! Export a frozen Virtax disk to a local raw image.
//!
//! Virtax has no disk-download API. Carryout copies the frozen disk, attaches
//! that copy to a helper machine **unmounted**, and streams the raw block
//! device out over exec. Leaving the disk unmounted keeps the exported bytes
//! identical to the frozen disk.

use crate::capture::{existing_point, point_disk_metadata};
use crate::{Result, VirtaxError};
use std::path::Path;
use std::time::Duration;
use tokio_stream::StreamExt;
use virtax::{Arrival, Block, Bytes, Client, Exec, PointId, RemoveDisks, Size, Written};

/// Outcome of exporting one frozen disk.
#[derive(Debug, Clone)]
pub struct ExportOutcome {
    pub point_id: String,
    pub frozen_disk_id: String,
    pub disk_block: String,
    pub output: String,
    pub bytes: u64,
}

async fn exec_text(client: &Client, machine: &virtax::MachineId, command: &str) -> Result<String> {
    let exec = Exec::new(["sh", "-c", command]).timeout(Duration::from_secs(120));
    let mut stream = client
        .machine(machine)
        .exec(exec, tokio_stream::empty())
        .await?;
    let mut stdout = Vec::new();
    let mut stderr = Vec::new();
    let mut exit = -1;
    while let Some(item) = stream.next().await {
        match item? {
            Written::Output(bytes) => stdout.extend_from_slice(&bytes),
            Written::Errors(bytes) => stderr.extend_from_slice(&bytes),
            Written::Exited(virtax::Ended::Code(code)) => exit = code,
            Written::Exited(virtax::Ended::Signal(_)) => exit = 128,
            _ => {}
        }
    }
    if exit != 0 {
        return Err(VirtaxError::Config(format!(
            "helper exec failed ({exit}): {}",
            String::from_utf8_lossy(&stderr)
        )));
    }
    Ok(String::from_utf8_lossy(&stdout).into_owned())
}

async fn exec_raw(client: &Client, machine: &virtax::MachineId, command: &str) -> Result<Vec<u8>> {
    let exec = Exec::new(["sh", "-c", command]).timeout(Duration::from_secs(600));
    let mut stream = client
        .machine(machine)
        .exec(exec, tokio_stream::empty())
        .await?;
    let mut stdout = Vec::new();
    let mut stderr = Vec::new();
    let mut exit = -1;
    while let Some(item) = stream.next().await {
        match item? {
            Written::Output(bytes) => stdout.extend_from_slice(&bytes),
            Written::Errors(bytes) => stderr.extend_from_slice(&bytes),
            Written::Exited(virtax::Ended::Code(code)) => exit = code,
            Written::Exited(virtax::Ended::Signal(_)) => exit = 128,
            _ => {}
        }
    }
    if exit != 0 {
        return Err(VirtaxError::Config(format!(
            "helper disk read failed ({exit}): {}",
            String::from_utf8_lossy(&stderr)
        )));
    }
    Ok(stdout)
}

/// Copy `point_id`'s disk and write its raw bytes to `output`.
pub async fn export_point_disk(
    client: &Client,
    point_id: &PointId,
    disk_block: Option<&str>,
    output: &Path,
) -> Result<ExportOutcome> {
    if output.exists() {
        return Err(VirtaxError::Config(format!(
            "export destination {} already exists",
            output.display()
        )));
    }
    let point = existing_point(client, point_id).await?;
    let meta = point_disk_metadata(&point, disk_block)?;
    let frozen = point
        .disks
        .iter()
        .find(|d| d.name == meta.disk_block_name)
        .ok_or_else(|| VirtaxError::Config("selected disk is missing from point".to_owned()))?;
    let boot = point
        .disks
        .iter()
        .find(|d| d.name == "boot")
        .unwrap_or(frozen);

    let copy = client
        .disk(&frozen.disk)
        .copy()
        .name(format!("carryout-export-{}", meta.disk_block_name))
        .wait()
        .await?;
    let helper_boot = client
        .disk(&boot.disk)
        .copy()
        .name("carryout-export-boot")
        .wait()
        .await?;

    let arrival = client
        .machines()
        .create_oci(&helper_boot.id, Size::new(1, Bytes::mib(256)))
        .name("carryout-export-helper")
        .command(["sleep"])
        .args(["3600"])
        .block(Block::new("data", &copy.id))
        .wait()
        .await?;
    let helper = match arrival {
        Arrival::Arrived(machine) => machine,
        other => {
            return Err(VirtaxError::Config(format!(
                "helper machine did not start: {other:?}"
            )));
        }
    };

    let result = async {
        let mounts = exec_text(client, &helper.id, "cat /proc/mounts").await?;
        if mounts.lines().any(|line| {
            let mut parts = line.split_whitespace();
            let _dev = parts.next();
            matches!(parts.next(), Some("/data" | "/export"))
        }) {
            return Err(VirtaxError::Config(
                "helper mounted the export disk; refusing to dump a mounted filesystem".to_owned(),
            ));
        }
        let expected = copy.size.get();
        let dev = exec_text(
            client,
            &helper.id,
            &format!(
                "for d in /sys/block/vd* /sys/block/sd* /sys/block/xvd*; do \
                   [ -e \"$d\" ] || continue; \
                   name=/dev/$(basename \"$d\"); \
                   bytes=$(($(cat \"$d/size\") * 512)); \
                   if [ \"$bytes\" -eq {expected} ]; then echo \"$name\"; exit 0; fi; \
                 done; exit 1"
            ),
        )
        .await?;
        let dev = dev.trim();
        if dev.is_empty() {
            return Err(VirtaxError::Config(
                "could not find the unmounted export disk in the helper machine".to_owned(),
            ));
        }
        let raw = exec_raw(
            client,
            &helper.id,
            &format!("dd if='{dev}' bs=1M status=none | base64"),
        )
        .await?;
        let decoded = decode_base64(&String::from_utf8_lossy(&raw))?;
        if decoded.len() as u64 != expected {
            return Err(VirtaxError::Config(format!(
                "exported {} bytes, Virtax disk size is {expected}",
                decoded.len()
            )));
        }
        if let Some(parent) = output.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent).map_err(|e| VirtaxError::Config(e.to_string()))?;
        }
        std::fs::write(output, &decoded).map_err(|e| VirtaxError::Config(e.to_string()))?;
        Ok(ExportOutcome {
            point_id: point.id.to_string(),
            frozen_disk_id: frozen.disk.to_string(),
            disk_block: meta.disk_block_name,
            output: output.display().to_string(),
            bytes: decoded.len() as u64,
        })
    }
    .await;

    let _ = client.machine(&helper.id).stop().force().wait().await;
    let _ = client
        .machine(&helper.id)
        .remove()
        .disks(RemoveDisks::All)
        .await;
    let _ = client.disk(&copy.id).remove().await;
    result
}

fn decode_base64(text: &str) -> Result<Vec<u8>> {
    fn val(c: u8) -> Option<u8> {
        match c {
            b'A'..=b'Z' => Some(c - b'A'),
            b'a'..=b'z' => Some(c - b'a' + 26),
            b'0'..=b'9' => Some(c - b'0' + 52),
            b'+' => Some(62),
            b'/' => Some(63),
            _ => None,
        }
    }
    let clean: Vec<u8> = text.bytes().filter(|b| !b.is_ascii_whitespace()).collect();
    if !clean.len().is_multiple_of(4) {
        return Err(VirtaxError::Config(
            "helper base64 output was truncated".to_owned(),
        ));
    }
    let mut out = Vec::with_capacity(clean.len() / 4 * 3);
    for chunk in clean.chunks(4) {
        let pad = usize::from(chunk[2] == b'=') + usize::from(chunk[3] == b'=');
        let n = [
            val(chunk[0]).unwrap_or(0),
            val(chunk[1]).unwrap_or(0),
            val(chunk[2]).unwrap_or(0),
            val(chunk[3]).unwrap_or(0),
        ];
        out.push((n[0] << 2) | (n[1] >> 4));
        if pad < 2 {
            out.push((n[1] << 4) | (n[2] >> 2));
        }
        if pad < 1 {
            out.push((n[2] << 6) | n[3]);
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::decode_base64;

    #[test]
    fn base64_roundtrip_keeps_raw_disk_bytes() {
        let raw = b"carryout-export-\0\xff-bytes";
        // "Y2FycnlvdXQtZXhwb3J0LQD/LWJ5dGVz" computed independently
        let encoded = "Y2FycnlvdXQtZXhwb3J0LQD/LWJ5dGVz";
        assert_eq!(decode_base64(encoded).unwrap(), raw);
    }
}
