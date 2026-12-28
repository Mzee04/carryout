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
            let mut stream = self
                .client
                .machine(&self.machine_id)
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
        let (pt, rec) = with_quiesce(&runner, qcfg, || async {
            client
                .machine(machine_id)
                .capture()
                .name(name_owned)
                .await
                .map_err(|e| CoreError::QuiesceFailed(format!("point capture failed: {e}")))
        })
        .await?;
        (pt.id, Some(rec))
    } else {
        let pt = client
            .machine(machine_id)
            .capture()
            .name(point_name)
            .await?;
        (pt.id, None)
    };

    let ready = client.point(&point_handle_id).ready().await?;
    if let PointState::Failed { why } = &ready.state {
        return Err(VirtaxError::CaptureFailed(format!(
            "point {} failed to reach ready state: {why}",
            ready.id
        )));
    }

    Ok(CapturedPoint {
        point: ready,
        quiesce: quiesce_record,
    })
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
