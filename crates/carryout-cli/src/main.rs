//! Carryout CLI: offsite incremental backup and cross-cluster streaming restore
//! for Virtax points and disks.

mod output;

use anyhow::{Context, Result, bail};
use carryout_core::chunker::ChunkConfig;
use carryout_core::manifest::{QuiesceRecord, VirtaxPointMetadata};
use carryout_core::quiesce::{LocalShellQuiesce, QuiesceConfig, with_quiesce};
use carryout_core::server::{RestoreHttpServer, download_http_stream};
use carryout_core::sparse::{create_synthetic_sparse_image, hash_file_blake3};
use carryout_core::store::{BackupOptions, RepoStore, check_zstd_level, source_size};
use carryout_virtax::capture::{
    capture_machine_point, check_disk_size, existing_point, point_disk_metadata,
};
use carryout_virtax::connect_from_env;
use carryout_virtax::restore::restore_snapshot_to_virtax;
use clap::{Parser, Subcommand};
use serde::{Deserialize, Serialize};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::{Duration, Instant};

#[derive(Debug, Parser)]
#[command(
    name = "carryout",
    version,
    about = "Offsite incremental backup and cross-cluster streaming restore for Virtax points and disks"
)]
struct Cli {
    /// Emit machine-readable JSON output.
    #[arg(long, global = true)]
    json: bool,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Capture a Virtax point with optional quiesce hooks. Export its disk, then use backup --virtax-point.
    Capture {
        /// Virtax machine ID (mch_...).
        #[arg(long)]
        virtax_machine: String,

        /// Virtax disk block name (defaults to the first disk, usually 'boot').
        #[arg(long)]
        disk_block: Option<String>,

        /// Name for the new Virtax point.
        #[arg(long, default_value = "snapshot")]
        name: String,

        /// Before-capture shell command run inside the Virtax oci machine.
        #[arg(long)]
        pre_quiesce: Option<String>,

        /// After-capture unquiesce shell command.
        #[arg(long, requires = "pre_quiesce")]
        post_quiesce: Option<String>,

        /// Quiesce hook timeout in seconds.
        #[arg(long, default_value_t = 30, value_parser = clap::value_parser!(u64).range(1..))]
        quiesce_timeout_secs: u64,
    },

    /// Export a frozen Virtax point disk to a local raw image. The copy is attached unmounted so the bytes match the frozen disk.
    Export {
        /// Virtax point ID (pnt_...).
        #[arg(long)]
        virtax_point: String,

        /// Disk block name on the point (defaults to the first disk, usually 'boot').
        #[arg(long)]
        disk_block: Option<String>,

        /// Destination raw image path. Must not already exist.
        #[arg(long)]
        output: PathBuf,
    },

    /// Back up a sparse disk image (optionally capturing a live Virtax point with a quiesce hook).
    Backup {
        /// Path to the Carryout content-addressed repository.
        #[arg(long)]
        repo: PathBuf,

        /// Path to the sparse raw disk image or block file to read with `SEEK_DATA`/`SEEK_HOLE`.
        #[arg(long)]
        image: PathBuf,

        /// Human-readable snapshot name.
        #[arg(long, default_value = "snapshot")]
        name: String,

        /// Optional parent snapshot ID (for fork lineage metadata).
        #[arg(long)]
        parent: Option<String>,

        /// Optional Virtax machine ID (mch_...) to capture a new Point immediately before reading --image.
        /// Prefer 'capture' followed by 'backup --virtax-point' when you need to export the captured disk first.
        #[arg(long, conflicts_with_all = ["virtax_point", "capture_record"])]
        virtax_machine: Option<String>,

        /// Attach metadata from an existing Virtax Point (pnt_...) without capturing a new one.
        #[arg(long, conflicts_with_all = ["capture_record", "pre_quiesce", "post_quiesce"])]
        virtax_point: Option<String>,

        /// JSON file saved by 'carryout capture --json'; keeps the point metadata and quiesce record.
        #[arg(long, conflicts_with_all = ["pre_quiesce", "post_quiesce"])]
        capture_record: Option<PathBuf>,

        /// Virtax disk block name on the captured Point (defaults to the first disk, usually 'boot').
        #[arg(long)]
        disk_block: Option<String>,

        /// Optional before-capture quiesce shell command (runs inside Virtax machine via Inside/Exec when --virtax-machine is set, or locally otherwise).
        #[arg(long)]
        pre_quiesce: Option<String>,

        /// Optional after-capture unquiesce shell command (also runs if the pre-hook or capture fails).
        #[arg(long, requires = "pre_quiesce")]
        post_quiesce: Option<String>,

        /// Quiesce hook timeout in seconds.
        #[arg(long, default_value_t = 30, value_parser = clap::value_parser!(u64).range(1..))]
        quiesce_timeout_secs: u64,

        /// Zstd compression level (1..=19).
        #[arg(long, default_value_t = 3, value_parser = clap::value_parser!(i32).range(1..=19))]
        zstd_level: i32,
    },

    /// Restore a snapshot to a local sparse file, serve it over HTTP/1.1, or stream it into a target Virtax cluster via disk from-url.
    Restore {
        /// Path to the Carryout repository.
        #[arg(long)]
        repo: PathBuf,

        /// Snapshot ID or unique snapshot name.
        #[arg(long)]
        snapshot: String,

        /// Local output file path (sparse restore). Must not already exist.
        #[arg(long)]
        output: Option<PathBuf>,

        /// Verify full-image BLAKE3 hash after local restore.
        #[arg(long, default_value_t = true)]
        verify: bool,

        /// Serve the snapshot as a streaming HTTP/1.1 raw disk image on this bind address (e.g. 0.0.0.0:8080).
        #[arg(long)]
        serve: Option<SocketAddr>,

        /// Restore directly into a target Virtax cluster (`VIRTAX_API` / `VIRTAX_API_KEY`) with this new disk name via disk from-url.
        #[arg(long)]
        virtax_disk_name: Option<String>,

        /// Local socket address for the embedded streaming HTTP server when using --virtax-disk-name.
        #[arg(long, default_value = "0.0.0.0:8080")]
        bind: SocketAddr,

        /// Public HTTP/HTTPS base URL reaching --bind (required for --virtax-disk-name because Virtax workers reject private/loopback URLs).
        #[arg(long)]
        advertise_url: Option<String>,

        /// URL-safe token required on the restore HTTP URL. Generated randomly if omitted.
        #[arg(long)]
        token: Option<String>,
    },

    /// List snapshots and aggregate cross-fork deduplication statistics.
    List {
        /// Path to the Carryout repository.
        #[arg(long)]
        repo: PathBuf,
    },

    /// Verify every chunk and full-image BLAKE3 digest of a snapshot.
    Verify {
        /// Path to the Carryout repository.
        #[arg(long)]
        repo: PathBuf,

        /// Snapshot ID or unique snapshot name.
        #[arg(long)]
        snapshot: String,
    },

    /// Run a zero-setup solo proof (<60s): sparse base + 2 forks, quiesce hook, cross-fork dedupe, HTTP/1.1 streaming restore, and byte-for-byte BLAKE3 verification.
    Demo {
        /// Logical size of each synthetic sparse disk in MiB.
        #[arg(long, default_value_t = 64)]
        size_mib: u64,
    },

    /// Run a local throughput & deduplication benchmark on synthetic Linux sparse images (no Virtax cluster).
    Bench {
        /// Logical size of each sparse disk in MiB.
        #[arg(long, default_value_t = 256)]
        size_mib: u64,

        /// Allocated data written to the base disk in MiB.
        #[arg(long, default_value_t = 32)]
        data_mib: u64,

        /// Number of forks derived from the base disk.
        #[arg(long, default_value_t = 3)]
        forks: usize,

        /// New data written to each fork in MiB.
        #[arg(long, default_value_t = 4)]
        delta_mib: u64,

        /// Zstd compression level.
        #[arg(long, default_value_t = 3)]
        zstd_level: i32,
    },
}

#[derive(Debug, Serialize)]
struct DemoReport {
    mode: &'static str,
    logical_size_mib: u64,
    base_snapshot_id: String,
    first_fork_snapshot_id: String,
    second_fork_snapshot_id: String,
    quiesce_pre_exit: i32,
    quiesce_post_exit: Option<i32>,
    total_logical_bytes: u64,
    total_data_bytes: u64,
    total_stored_compressed_bytes: u64,
    logical_reduction_ratio: f64,
    fork_b_deduped_raw_bytes: u64,
    http_stream_bytes: u64,
    http_stream_ms: u64,
    http_stream_mib_per_sec: f64,
    byte_for_byte_blake3_match: bool,
}

#[derive(Debug, Serialize)]
struct BenchForkResult {
    name: String,
    logical_bytes: u64,
    data_extent_bytes: u64,
    hole_bytes: u64,
    new_chunks: u64,
    deduped_chunks: u64,
    new_raw_bytes: u64,
    deduped_raw_bytes: u64,
    new_compressed_bytes: u64,
    duration_ms: u64,
    logical_throughput_mib_per_sec: f64,
    data_throughput_mib_per_sec: f64,
}

#[derive(Debug, Serialize)]
struct BenchReport {
    mode: &'static str,
    environment: EnvironmentInfo,
    config: BenchConfigReport,
    snapshots: Vec<BenchForkResult>,
    total_logical_bytes: u64,
    total_data_bytes: u64,
    total_stored_compressed_bytes: u64,
    overall_logical_reduction_ratio: f64,
    cross_fork_data_reduction_ratio: f64,
    http_restore_bytes: u64,
    http_restore_ms: u64,
    http_restore_mib_per_sec: f64,
    verified_blake3: bool,
}

#[derive(Debug, Serialize)]
struct EnvironmentInfo {
    os: String,
    arch: String,
    kernel: String,
    logical_cpus: usize,
}

#[derive(Debug, Serialize)]
struct BenchConfigReport {
    size_mib: u64,
    data_mib: u64,
    forks: usize,
    delta_mib: u64,
    zstd_level: i32,
}

/// Saved output of a separate Virtax capture.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CaptureRecord {
    virtax: VirtaxPointMetadata,
    quiesce: Option<QuiesceRecord>,
}

fn restore_token(token: Option<String>) -> Result<String> {
    use std::fmt::Write as _;
    use std::io::Read as _;
    if let Some(token) = token {
        if token.is_empty()
            || !token
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        {
            bail!("--token must contain only ASCII letters, digits, '-' or '_'");
        }
        return Ok(token);
    }
    let mut bytes = [0u8; 16];
    std::fs::File::open("/dev/urandom")
        .and_then(|mut f| f.read_exact(&mut bytes))
        .context("generating a restore token; pass --token to supply one")?;
    let mut out = String::with_capacity(32);
    for b in bytes {
        write!(out, "{b:02x}")?;
    }
    Ok(out)
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    match cli.command {
        Commands::Capture {
            virtax_machine,
            disk_block,
            name,
            pre_quiesce,
            post_quiesce,
            quiesce_timeout_secs,
        } => {
            carryout_virtax::check_env()
                .context("checking Virtax credentials; local demo, bench, and file backups need no credentials")?;
            let machine_id: virtax::MachineId = virtax_machine
                .parse()
                .context("parsing Virtax machine ID (expected mch_...)")?;
            let client = connect_from_env()
                .await
                .context("connecting to Virtax control API")?;
            let qcfg = pre_quiesce.map(|pre_command| QuiesceConfig {
                pre_command,
                post_command: post_quiesce,
                timeout: Duration::from_secs(quiesce_timeout_secs),
            });
            let captured = capture_machine_point(&client, &machine_id, &name, qcfg.as_ref())
                .await
                .context("capturing Virtax point")?;
            let meta = point_disk_metadata(&captured.point, disk_block.as_deref())?;
            let record = CaptureRecord {
                virtax: meta,
                quiesce: captured.quiesce,
            };
            if cli.json {
                println!("{}", serde_json::to_string_pretty(&record)?);
            } else {
                let m = &record.virtax;
                println!("Virtax point:  {}", m.point_id);
                println!("Machine:       {}", m.machine_id);
                println!(
                    "Frozen disk:   {} (block '{}')",
                    m.frozen_disk_id, m.disk_block_name
                );
                println!(
                    "Export this disk to a raw image, then run: carryout backup --repo <REPO> --image <IMAGE> --virtax-point {}",
                    m.point_id
                );
            }
        }

        Commands::Export {
            virtax_point,
            disk_block,
            output,
        } => {
            carryout_virtax::check_env().context("checking Virtax credentials for export")?;
            let point_id: virtax::PointId = virtax_point
                .parse()
                .context("parsing Virtax point ID (expected pnt_...)")?;
            let client = connect_from_env()
                .await
                .context("connecting to Virtax control API")?;
            let outcome = carryout_virtax::export::export_point_disk(
                &client,
                &point_id,
                disk_block.as_deref(),
                &output,
            )
            .await
            .context("exporting Virtax disk")?;
            if cli.json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&serde_json::json!({
                        "point_id": outcome.point_id,
                        "frozen_disk_id": outcome.frozen_disk_id,
                        "disk_block": outcome.disk_block,
                        "output": outcome.output,
                        "bytes": outcome.bytes,
                    }))?
                );
            } else {
                println!("Exported point {}", outcome.point_id);
                println!(
                    "Frozen disk:   {} ({})",
                    outcome.frozen_disk_id, outcome.disk_block
                );
                println!(
                    "Output:        {} ({} bytes)",
                    outcome.output, outcome.bytes
                );
                println!(
                    "Next:          carryout backup --repo <REPO> --image {} --virtax-point {}",
                    outcome.output, outcome.point_id
                );
            }
        }

        Commands::Backup {
            repo,
            image,
            name,
            parent,
            virtax_machine,
            virtax_point,
            capture_record,
            disk_block,
            pre_quiesce,
            post_quiesce,
            quiesce_timeout_secs,
            zstd_level,
        } => {
            let uses_virtax =
                virtax_machine.is_some() || virtax_point.is_some() || capture_record.is_some();
            if uses_virtax {
                carryout_virtax::check_env().context(
                    "checking Virtax credentials; local demo, bench, and file backups need no credentials",
                )?;
            } else if disk_block.is_some() {
                bail!(
                    "--disk-block requires --virtax-machine, --virtax-point, or --capture-record"
                );
            }
            let saved: Option<CaptureRecord> = match &capture_record {
                Some(path) => {
                    let bytes = std::fs::read(path)
                        .with_context(|| format!("reading capture record {}", path.display()))?;
                    Some(serde_json::from_slice(&bytes).context(
                        "parsing capture record (expected output of 'carryout capture --json')",
                    )?)
                }
                None => None,
            };
            if let Some(saved) = &saved
                && let Some(block) = &disk_block
                && block != &saved.virtax.disk_block_name
            {
                bail!(
                    "--disk-block '{block}' differs from the capture record's block '{}'",
                    saved.virtax.disk_block_name
                );
            }
            check_zstd_level(zstd_level)?;
            // Do not create a Virtax point or open a new repository for an unreadable source.
            let image_size = source_size(&image)?;
            let resolved_parent = if let Some(p) = &parent {
                Some(
                    RepoStore::open_existing(&repo)?
                        .load_manifest(p)
                        .with_context(|| format!("finding parent snapshot '{p}'"))?
                        .id,
                )
            } else {
                None
            };
            let chunk_config = ChunkConfig {
                zstd_level,
                ..Default::default()
            };
            let quiesce_cfg = pre_quiesce.map(|pre| QuiesceConfig {
                pre_command: pre,
                post_command: post_quiesce,
                timeout: Duration::from_secs(quiesce_timeout_secs),
            });

            let (virtax_meta, quiesce_rec): (Option<VirtaxPointMetadata>, Option<QuiesceRecord>) =
                if uses_virtax {
                    // Create the repository before touching the cluster, so an
                    // unwritable path fails before a point is captured.
                    let _ = RepoStore::open(&repo)?;
                    let client = connect_from_env()
                        .await
                        .context("connecting to Virtax control API")?;
                    let (point, record, saved_block) = if let Some(mch_str) = virtax_machine {
                        let machine_id: virtax::MachineId = mch_str
                            .parse()
                            .context("parsing Virtax machine ID (expected mch_...)")?;
                        let captured = capture_machine_point(
                            &client,
                            &machine_id,
                            &name,
                            quiesce_cfg.as_ref(),
                        )
                        .await
                        .context("capturing Virtax point")?;
                        (captured.point, captured.quiesce, None)
                    } else if let Some(saved) = saved {
                        let id: virtax::PointId = saved
                            .virtax
                            .point_id
                            .parse()
                            .context("parsing Virtax point ID")?;
                        let point = existing_point(&client, &id).await?;
                        (point, saved.quiesce, Some(saved.virtax.disk_block_name))
                    } else {
                        let id: virtax::PointId = virtax_point
                            .as_deref()
                            .unwrap_or_default()
                            .parse()
                            .context("parsing Virtax point ID (expected pnt_...)")?;
                        (existing_point(&client, &id).await?, None, None)
                    };
                    let block = disk_block.as_deref().or(saved_block.as_deref());
                    let meta = point_disk_metadata(&point, block)?;
                    check_disk_size(&client, &point, &meta, image_size).await?;
                    (Some(meta), record)
                } else {
                    (None, None)
                };
            let virtax_used = virtax_meta.is_some();
            let point_note = virtax_meta
                .as_ref()
                .map(|m| format!("Virtax point {} is retained", m.point_id));

            let store = RepoStore::open(&repo)?;
            let opts = BackupOptions {
                name,
                source_kind: if virtax_used {
                    "virtax-point"
                } else {
                    "local-sparse"
                }
                .to_owned(),
                parent_snapshot: resolved_parent,
                chunk_config,
                quiesce: quiesce_rec,
                virtax: virtax_meta,
            };

            let manifest = if !virtax_used && let Some(qcfg) = quiesce_cfg {
                // Local backups have no separate snapshot: keep the source
                // quiesced until the entire image has been read and stored.
                let mut stored_id = None;
                let cancel = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
                let cancel_flag = std::sync::Arc::clone(&cancel);
                tokio::spawn(async move {
                    wait_for_cli_interrupt().await;
                    cancel_flag.store(true, std::sync::atomic::Ordering::Relaxed);
                });
                let store_for_backup = store.clone();
                let image_for_backup = image.clone();
                let result = with_quiesce(&LocalShellQuiesce, &qcfg, || async {
                    let stored = tokio::task::spawn_blocking(move || {
                        store_for_backup.backup_file_cancellable(
                            &image_for_backup,
                            opts,
                            Some(cancel.as_ref()),
                        )
                    })
                    .await
                    .map_err(|e| {
                        carryout_core::CoreError::InvalidArgument(format!(
                            "backup task failed: {e}"
                        ))
                    })??;
                    stored_id = Some(stored.id.clone());
                    Ok(stored)
                })
                .await;
                let (stored, rec) = match result {
                    Ok(v) => v,
                    Err(e) => {
                        if let Some(id) = stored_id {
                            store.discard_snapshot(&id)?;
                        }
                        return Err(e.into());
                    }
                };
                let mut stored = stored;
                if let Err(e) = store.record_quiesce(&mut stored, rec) {
                    let _ = store.discard_snapshot(&stored.id);
                    return Err(e.into());
                }
                stored
            } else {
                store.backup_file(&image, opts).map_err(|e| {
                    let e = anyhow::Error::from(e);
                    match &point_note {
                        Some(note) => e.context(note.clone()),
                        None => e,
                    }
                })?
            };

            if cli.json {
                println!("{}", serde_json::to_string_pretty(&manifest)?);
            } else {
                output::print_snapshot_summary(&manifest);
            }
        }

        Commands::Restore {
            repo,
            snapshot,
            output: out_path,
            verify,
            serve,
            virtax_disk_name,
            bind,
            advertise_url,
            token,
        } => {
            let target_count = usize::from(out_path.is_some())
                + usize::from(serve.is_some())
                + usize::from(virtax_disk_name.is_some());
            if target_count > 1 {
                bail!(
                    "choose only one of --output <PATH>, --serve <ADDR>, or --virtax-disk-name <NAME>"
                );
            }
            let http = serve.is_some() || virtax_disk_name.is_some();
            if token.is_some() && !http {
                bail!("--token requires --serve or --virtax-disk-name");
            }
            if advertise_url.is_some() && virtax_disk_name.is_none() {
                bail!("--advertise-url requires --virtax-disk-name");
            }
            let token = if http {
                Some(restore_token(token)?)
            } else {
                None
            };
            let store = RepoStore::open_existing(&repo)?;
            if !cli.json {
                eprintln!("Restore stage 1/3: load and verify snapshot '{snapshot}'");
            }

            if let Some(disk_name) = virtax_disk_name {
                if !cli.json {
                    eprintln!("Restore stage 2/3: serve snapshot and import into Virtax");
                }
                let advertise = advertise_url.ok_or_else(|| {
                    anyhow::anyhow!(
                        "--advertise-url is required with --virtax-disk-name (Virtax workers reject private/loopback URLs)"
                    )
                })?;
                carryout_virtax::restore::validate_public_advertise_url(&advertise)?;
                let client = connect_from_env()
                    .await
                    .context("connecting to target Virtax cluster")?;
                let outcome = restore_snapshot_to_virtax(
                    &client, store, &snapshot, &disk_name, bind, &advertise, token,
                )
                .await?;
                if cli.json {
                    let val = serde_json::json!({
                        "disk_id": outcome.disk.id.to_string(),
                        "disk_name": outcome.disk.name,
                        "snapshot_id": outcome.snapshot_id,
                        "advertised_url": outcome.advertised_url.split('?').next().unwrap_or_default(),
                        "bytes_streamed": outcome.bytes_streamed,
                        "duration_ms": outcome.duration_ms,
                    });
                    println!("{}", serde_json::to_string_pretty(&val)?);
                } else {
                    println!(
                        "Restored to Virtax disk: {} ({})",
                        outcome.disk.id, outcome.disk.name
                    );
                    println!(
                        "Streamed:                {} in {} ms",
                        output::format_bytes(outcome.bytes_streamed),
                        outcome.duration_ms
                    );
                    println!("Restore stage 3/3: Virtax disk is ready");
                }
            } else if let Some(bind_addr) = serve {
                let server = RestoreHttpServer::start(store, &snapshot, bind_addr, token).await?;
                if cli.json {
                    println!(
                        "{}",
                        serde_json::json!({ "snapshot_id": snapshot, "url": server.local_url() })
                    );
                } else {
                    println!("Serving snapshot '{snapshot}' at {}", server.local_url());
                    println!("Press Ctrl+C to stop.");
                }
                wait_for_stop().await?;
                let shutdown_text = format!(
                    "Shutting down (served {}, {} requests).",
                    output::format_bytes(server.bytes_served()),
                    server.requests_completed()
                );
                if cli.json {
                    eprintln!("{shutdown_text}");
                } else {
                    println!("{shutdown_text}");
                }
                server.shutdown().await;
            } else if let Some(dest) = out_path {
                if !cli.json {
                    eprintln!("Restore stage 2/3: write sparse image");
                }
                let started = Instant::now();
                let manifest = store.restore_to_file(&snapshot, &dest, verify)?;
                if !cli.json {
                    eprintln!("Restore stage 3/3: verify restored bytes");
                }
                let elapsed_ms = started.elapsed().as_millis().max(1) as u64;
                if cli.json {
                    let val = serde_json::json!({
                        "snapshot_id": manifest.id,
                        "output": dest.display().to_string(),
                        "logical_size": manifest.logical_size,
                        "image_blake3": manifest.image_blake3,
                        "verified": verify,
                        "duration_ms": elapsed_ms,
                    });
                    println!("{}", serde_json::to_string_pretty(&val)?);
                } else {
                    println!("Restored {} -> {}", manifest.id, dest.display());
                    println!(
                        "Size: {} in {} ms (verified={verify}, blake3={})",
                        output::format_bytes(manifest.logical_size),
                        elapsed_ms,
                        manifest.image_blake3
                    );
                }
            } else {
                bail!(
                    "specify one of --output <PATH>, --serve <ADDR>, or --virtax-disk-name <NAME>"
                );
            }
        }

        Commands::List { repo } => {
            let store = RepoStore::open_existing(&repo)?;
            let snapshots = store.list_snapshots()?;
            let summary = store.summary()?;
            if cli.json {
                let val = serde_json::json!({
                    "summary": summary,
                    "snapshots": snapshots,
                });
                println!("{}", serde_json::to_string_pretty(&val)?);
            } else {
                output::print_repo_summary(&summary);
                println!();
                for s in snapshots {
                    println!(
                        "{}  {:16}  logical={:>9}  new_zst={:>9}  deduped={:>9}  {}",
                        s.id,
                        s.name,
                        output::format_bytes(s.logical_size),
                        output::format_bytes(s.stats.new_compressed_bytes),
                        output::format_bytes(s.stats.deduped_raw_bytes),
                        s.created_at.format("%Y-%m-%d %H:%M:%S UTC")
                    );
                }
            }
        }

        Commands::Verify { repo, snapshot } => {
            let store = RepoStore::open_existing(&repo)?;
            let report = store.verify_snapshot(&snapshot)?;
            if cli.json {
                let val = serde_json::json!({
                    "snapshot_id": report.snapshot_id,
                    "total_chunks": report.total_chunks,
                    "unique_chunks_verified": report.unique_chunks_verified,
                    "logical_size": report.logical_size,
                    "image_blake3": report.image_blake3,
                    "ok": report.ok,
                });
                println!("{}", serde_json::to_string_pretty(&val)?);
            } else {
                println!(
                    "VERIFIED {}: {} chunks ({} unique), {}, blake3={}",
                    report.snapshot_id,
                    report.total_chunks,
                    report.unique_chunks_verified,
                    output::format_bytes(report.logical_size),
                    report.image_blake3
                );
            }
        }

        Commands::Demo { size_mib } => {
            run_demo(size_mib, cli.json).await?;
        }

        Commands::Bench {
            size_mib,
            data_mib,
            forks,
            delta_mib,
            zstd_level,
        } => {
            run_bench(size_mib, data_mib, forks, delta_mib, zstd_level, cli.json).await?;
        }
    }

    Ok(())
}

fn synthetic_workload(len: usize, seed: u64) -> Vec<u8> {
    // Mix structured/compressible OS/DB pages (60%) with high-entropy blocks (40%)
    // to model a realistic VM ext4 + Postgres/SQLite disk image.
    let mut out = vec![0u8; len];
    let mut s = seed;
    let page = 4096usize;
    for (idx, chunk) in out.chunks_mut(page).enumerate() {
        if idx % 5 < 3 {
            let pattern = format!("virtax-ext4-page-{seed:04x}-{idx:08x}-carryout-");
            let pb = pattern.as_bytes();
            for (i, b) in chunk.iter_mut().enumerate() {
                *b = pb[i % pb.len()];
            }
        } else {
            for word in chunk.chunks_mut(8) {
                s = s.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
                let bytes = s.to_le_bytes();
                let n = word.len();
                word.copy_from_slice(&bytes[..n]);
            }
        }
    }
    out
}

async fn run_demo(size_mib: u64, json: bool) -> Result<()> {
    let logical_size = mib_bytes(size_mib)?;
    let base_extent_mib = (size_mib / 16).max(2);
    let base_extent = usize::try_from(mib_bytes(base_extent_mib)?)?;
    let off_b = (logical_size / 2) & !4095;
    let off_delta = ((logical_size * 3) / 4) & !4095;
    let delta_size = 1024 * 1024; // 1 MiB per fork
    if base_extent as u64 > off_b
        || off_b + base_extent as u64 > off_delta
        || off_delta + delta_size as u64 > logical_size
    {
        bail!("demo --size-mib must be at least 8 (got {size_mib})");
    }
    let temp = tempfile::Builder::new()
        .prefix("carryout-demo-")
        .tempdir()?;
    let dir = temp.path().to_path_buf();

    let repo = RepoStore::open(dir.join("repo"))?;

    let base_a = synthetic_workload(base_extent, 0x101);
    let base_b = synthetic_workload(base_extent, 0x202);
    let first_fork_delta = synthetic_workload(delta_size, 0xA01);
    let second_fork_delta = synthetic_workload(delta_size, 0xB02);

    let base_img = dir.join("base.raw");
    let first_fork_img = dir.join("fork-a.raw");
    let second_fork_img = dir.join("fork-b.raw");

    create_synthetic_sparse_image(&base_img, logical_size, &[(0, &base_a), (off_b, &base_b)])?;
    create_synthetic_sparse_image(
        &first_fork_img,
        logical_size,
        &[
            (0, &base_a),
            (off_b, &base_b),
            (off_delta, &first_fork_delta),
        ],
    )?;
    create_synthetic_sparse_image(
        &second_fork_img,
        logical_size,
        &[
            (0, &base_a),
            (off_b, &base_b),
            (off_delta, &second_fork_delta),
        ],
    )?;

    let qcfg = QuiesceConfig {
        pre_command: "sync && echo 'carryout-quiesce: flushed'".to_owned(),
        post_command: Some("echo 'carryout-unquiesce: resumed'".to_owned()),
        timeout: Duration::from_secs(10),
    };
    let (base_snap, qrec) = with_quiesce(&LocalShellQuiesce, &qcfg, || async {
        repo.backup_file(
            &base_img,
            BackupOptions {
                name: "point-base".to_owned(),
                ..Default::default()
            },
        )
    })
    .await?;

    let first_fork_snap = repo.backup_file(
        &first_fork_img,
        BackupOptions {
            name: "point-fork-a".to_owned(),
            parent_snapshot: Some(base_snap.id.clone()),
            ..Default::default()
        },
    )?;

    let second_fork_snap = repo.backup_file(
        &second_fork_img,
        BackupOptions {
            name: "point-fork-b".to_owned(),
            parent_snapshot: Some(base_snap.id.clone()),
            ..Default::default()
        },
    )?;

    let _ = repo.verify_snapshot(&second_fork_snap.id)?;
    let summary = repo.summary()?;

    // Stream Fork B over embedded HTTP/1.1 restore server (same wire path Virtax disk from-url uses).
    let token = "demo-onetime-tok".to_owned();
    let server = RestoreHttpServer::start(
        repo.clone(),
        &second_fork_snap.id,
        "127.0.0.1:0".parse()?,
        Some(token.clone()),
    )
    .await?;
    let restored_path = dir.join("restored-fork-b.raw");
    let req_path = format!("/disks/{}.raw?token={token}", second_fork_snap.id);
    let t0 = Instant::now();
    let (streamed_bytes, streamed_hash) =
        download_http_stream(server.local_addr(), &req_path, &restored_path).await?;
    let stream_ms = t0.elapsed().as_millis().max(1) as u64;
    server.shutdown().await;

    let original_hash = hash_file_blake3(&second_fork_img)?;
    let exact_match = streamed_hash == original_hash && streamed_bytes == logical_size;
    let stream_mib_s = (streamed_bytes as f64 / (1024.0 * 1024.0)) / (stream_ms as f64 / 1000.0);

    let report = DemoReport {
        mode: "local-synthetic",
        logical_size_mib: size_mib,
        base_snapshot_id: base_snap.id,
        first_fork_snapshot_id: first_fork_snap.id,
        second_fork_snapshot_id: second_fork_snap.id,
        quiesce_pre_exit: qrec.pre_exit_code,
        quiesce_post_exit: qrec.post_exit_code,
        total_logical_bytes: summary.total_logical_bytes,
        total_data_bytes: summary.total_data_bytes,
        total_stored_compressed_bytes: summary.total_stored_compressed_bytes,
        logical_reduction_ratio: summary.overall_reduction_ratio,
        fork_b_deduped_raw_bytes: second_fork_snap.stats.deduped_raw_bytes,
        http_stream_bytes: streamed_bytes,
        http_stream_ms: stream_ms,
        http_stream_mib_per_sec: stream_mib_s,
        byte_for_byte_blake3_match: exact_match,
    };

    temp.close()?;

    if json {
        println!("{}", serde_json::to_string_pretty(&report)?);
    } else {
        println!("Carryout local demo (synthetic sparse images; no Virtax cluster)");
        println!("-----------------------------------------------------------------");
        println!(
            "3 sparse disks ({} MiB each = {} logical, {} allocated data)",
            size_mib,
            output::format_bytes(report.total_logical_bytes),
            output::format_bytes(report.total_data_bytes)
        );
        println!(
            "Quiesce hook:      pre exit={}, post exit={:?}",
            report.quiesce_pre_exit, report.quiesce_post_exit
        );
        println!(
            "Cross-fork dedupe: Fork B reused {} from base; repo stored {} ({:.2}x logical reduction)",
            output::format_bytes(report.fork_b_deduped_raw_bytes),
            output::format_bytes(report.total_stored_compressed_bytes),
            report.logical_reduction_ratio
        );
        println!(
            "HTTP/1.1 restore:  streamed {} in {} ms ({:.1} MiB/s)",
            output::format_bytes(report.http_stream_bytes),
            report.http_stream_ms,
            report.http_stream_mib_per_sec
        );
        println!(
            "Byte-for-byte OK:  {} (BLAKE3 comparison)",
            report.byte_for_byte_blake3_match
        );
    }

    if !exact_match {
        bail!("restored image hash did not match original!");
    }
    Ok(())
}

async fn run_bench(
    size_mib: u64,
    data_mib: u64,
    forks: usize,
    delta_mib: u64,
    zstd_level: i32,
    json: bool,
) -> Result<()> {
    check_zstd_level(zstd_level)?;
    if data_mib < 2 || !data_mib.is_multiple_of(2) {
        bail!("bench --data-mib must be an even number of at least 2 (got {data_mib})");
    }
    let total_data = data_mib
        .checked_add(delta_mib)
        .ok_or_else(|| anyhow::anyhow!("benchmark sizes are too large"))?;
    if total_data >= size_mib {
        bail!("size_mib ({size_mib}) must be greater than data_mib + delta_mib ({total_data})");
    }
    let logical_size = mib_bytes(size_mib)?;
    let half_data = usize::try_from(mib_bytes(data_mib / 2)?)?;
    let delta_bytes = usize::try_from(mib_bytes(delta_mib)?)?;
    let second = (logical_size / 3) & !4095;
    let third = (logical_size / 3 * 2 + (logical_size % 3) * 2 / 3) & !4095;
    if half_data as u64 > second
        || second + half_data as u64 > third
        || third + delta_bytes as u64 > logical_size
    {
        bail!(
            "benchmark data does not fit without overlapping; increase --size-mib or reduce --data-mib/--delta-mib"
        );
    }

    let base_part1 = synthetic_workload(half_data, 0x1111);
    let base_part2 = synthetic_workload(half_data, 0x2222);
    let temp = tempfile::Builder::new()
        .prefix("carryout-bench-")
        .tempdir()?;
    let dir = temp.path().to_path_buf();

    let repo = RepoStore::open(dir.join("repo"))?;
    let off_p2 = (logical_size / 3) & !4095;
    let off_delta = ((logical_size * 2) / 3) & !4095;

    let chunk_config = ChunkConfig {
        zstd_level,
        ..Default::default()
    };

    let base_path = dir.join("base.raw");
    create_synthetic_sparse_image(
        &base_path,
        logical_size,
        &[(0, &base_part1), (off_p2, &base_part2)],
    )?;

    let mut snap_results = Vec::new();
    let base_snap = repo.backup_file(
        &base_path,
        BackupOptions {
            name: "base".to_owned(),
            chunk_config,
            ..Default::default()
        },
    )?;
    snap_results.push(bench_row(&base_snap));

    let mut last_snap_id = base_snap.id.clone();
    let mut last_img_path = base_path.clone();

    for i in 1..=forks {
        let delta = synthetic_workload(delta_bytes, 0x3000 + i as u64);
        let fork_path = dir.join(format!("fork-{i}.raw"));
        create_synthetic_sparse_image(
            &fork_path,
            logical_size,
            &[(0, &base_part1), (off_p2, &base_part2), (off_delta, &delta)],
        )?;
        let snap = repo.backup_file(
            &fork_path,
            BackupOptions {
                name: format!("fork-{i}"),
                parent_snapshot: Some(base_snap.id.clone()),
                chunk_config,
                ..Default::default()
            },
        )?;
        last_snap_id.clone_from(&snap.id);
        last_img_path = fork_path;
        snap_results.push(bench_row(&snap));
    }

    let summary = repo.summary()?;

    // Benchmark HTTP/1.1 streaming restore of the final fork.
    let server = RestoreHttpServer::start(
        repo.clone(),
        &last_snap_id,
        "127.0.0.1:0".parse()?,
        Some("bench-tok".to_owned()),
    )
    .await?;
    let restored = dir.join("restored.raw");
    let req_path = format!("/disks/{last_snap_id}.raw?token=bench-tok");
    let t0 = Instant::now();
    let (stream_bytes, stream_hash) =
        download_http_stream(server.local_addr(), &req_path, &restored).await?;
    let stream_ms = t0.elapsed().as_millis().max(1) as u64;
    server.shutdown().await;

    let expected_hash = hash_file_blake3(&last_img_path)?;
    let verified = stream_hash == expected_hash && stream_bytes == logical_size;
    let stream_mib_s = (stream_bytes as f64 / (1024.0 * 1024.0)) / (stream_ms as f64 / 1000.0);

    let data_reduction = if summary.total_stored_compressed_bytes == 0 {
        1.0
    } else {
        summary.total_data_bytes as f64 / summary.total_stored_compressed_bytes as f64
    };

    let kernel = std::fs::read_to_string("/proc/sys/kernel/osrelease")
        .map_or_else(|_| "unknown".to_owned(), |s| s.trim().to_owned());

    let report = BenchReport {
        mode: "local-synthetic",
        environment: EnvironmentInfo {
            os: std::env::consts::OS.to_owned(),
            arch: std::env::consts::ARCH.to_owned(),
            kernel,
            logical_cpus: std::thread::available_parallelism().map_or(1, std::num::NonZero::get),
        },
        config: BenchConfigReport {
            size_mib,
            data_mib,
            forks,
            delta_mib,
            zstd_level,
        },
        snapshots: snap_results,
        total_logical_bytes: summary.total_logical_bytes,
        total_data_bytes: summary.total_data_bytes,
        total_stored_compressed_bytes: summary.total_stored_compressed_bytes,
        overall_logical_reduction_ratio: summary.overall_reduction_ratio,
        cross_fork_data_reduction_ratio: data_reduction,
        http_restore_bytes: stream_bytes,
        http_restore_ms: stream_ms,
        http_restore_mib_per_sec: stream_mib_s,
        verified_blake3: verified,
    };

    temp.close()?;

    if json {
        println!("{}", serde_json::to_string_pretty(&report)?);
    } else {
        println!(
            "Carryout local benchmark: synthetic sparse images, localhost HTTP, no Virtax cluster"
        );
        println!(
            "Environment ({} {} kernel {}, {} vCPUs)",
            report.environment.os,
            report.environment.arch,
            report.environment.kernel,
            report.environment.logical_cpus
        );
        println!("----------------------------------------------------------------");
        for row in &report.snapshots {
            println!(
                "{:<8} logical={:>9} data={:>9} new_zst={:>9} deduped={:>9} {:>5}ms  logical={:>7.1} MiB/s  data={:>6.1} MiB/s",
                row.name,
                output::format_bytes(row.logical_bytes),
                output::format_bytes(row.data_extent_bytes),
                output::format_bytes(row.new_compressed_bytes),
                output::format_bytes(row.deduped_raw_bytes),
                row.duration_ms,
                row.logical_throughput_mib_per_sec,
                row.data_throughput_mib_per_sec
            );
        }
        println!("----------------------------------------------------------------");
        println!(
            "Total logical:   {} | Total allocated data: {} | Stored compressed: {}",
            output::format_bytes(report.total_logical_bytes),
            output::format_bytes(report.total_data_bytes),
            output::format_bytes(report.total_stored_compressed_bytes)
        );
        println!(
            "Reduction:       {:.2}x logical (sparse+dedupe+zstd), {:.2}x on allocated data",
            report.overall_logical_reduction_ratio, report.cross_fork_data_reduction_ratio
        );
        println!(
            "HTTP/1.1 stream: {} in {} ms ({:.1} MiB/s), BLAKE3 verified={}",
            output::format_bytes(report.http_restore_bytes),
            report.http_restore_ms,
            report.http_restore_mib_per_sec,
            report.verified_blake3
        );
    }

    if !verified {
        bail!("benchmark HTTP restore BLAKE3 verification failed");
    }
    Ok(())
}

fn mib_bytes(mib: u64) -> Result<u64> {
    // Leave room for the multiplication by three used to place synthetic data.
    mib.checked_mul(1024 * 1024)
        .filter(|v| *v <= u64::MAX / 3)
        .ok_or_else(|| anyhow::anyhow!("size is too large: {mib} MiB"))
}

async fn wait_for_cli_interrupt() {
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

async fn wait_for_stop() -> Result<()> {
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        tokio::select! {
            r = tokio::signal::ctrl_c() => r?,
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await?;
    Ok(())
}

fn bench_row(m: &carryout_core::manifest::SnapshotManifest) -> BenchForkResult {
    let secs = (m.stats.duration_ms.max(1) as f64) / 1000.0;
    let data_mib_s = (m.stats.data_extent_bytes as f64 / (1024.0 * 1024.0)) / secs;
    BenchForkResult {
        name: m.name.clone(),
        logical_bytes: m.logical_size,
        data_extent_bytes: m.stats.data_extent_bytes,
        hole_bytes: m.stats.hole_bytes,
        new_chunks: m.stats.new_chunks,
        deduped_chunks: m.stats.deduped_chunks,
        new_raw_bytes: m.stats.new_raw_bytes,
        deduped_raw_bytes: m.stats.deduped_raw_bytes,
        new_compressed_bytes: m.stats.new_compressed_bytes,
        duration_ms: m.stats.duration_ms,
        logical_throughput_mib_per_sec: m.stats.throughput_mib_per_sec,
        data_throughput_mib_per_sec: data_mib_s,
    }
}
