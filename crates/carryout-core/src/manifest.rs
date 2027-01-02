//! Serializable manifests for snapshots, disks, sparse extents, and Virtax metadata.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Schema version for Carryout snapshot manifests.
pub const MANIFEST_VERSION: u32 = 1;

/// Metadata captured from a Virtax Point / Machine when backing up a live cluster.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct VirtaxPointMetadata {
    pub point_id: String,
    pub machine_id: String,
    pub point_name: String,
    pub machine_kind: String,
    pub cpus: u32,
    pub memory_bytes: u64,
    pub disk_block_name: String,
    pub frozen_disk_id: String,
    pub labels: BTreeMap<String, String>,
    pub tags: Vec<String>,
}

/// Record of a before-capture quiesce (and optional after-capture unquiesce) hook.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct QuiesceRecord {
    pub pre_command: String,
    pub post_command: Option<String>,
    pub pre_exit_code: i32,
    pub post_exit_code: Option<i32>,
    pub pre_duration_ms: u64,
    pub post_duration_ms: Option<u64>,
    pub pre_stdout_excerpt: String,
    pub pre_stderr_excerpt: String,
}

/// A single entry in a disk's ordered extent map: either a sparse hole (all zeros)
/// or a content-addressed compressed chunk.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ExtentEntry {
    Hole {
        offset: u64,
        len: u64,
    },
    Chunk {
        offset: u64,
        len: u64,
        blake3: String,
        compressed_len: u64,
    },
}

/// Full backup statistics for a single snapshot operation.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct BackupStats {
    pub logical_bytes: u64,
    pub data_extent_bytes: u64,
    pub hole_bytes: u64,
    pub total_chunks: u64,
    pub new_chunks: u64,
    pub deduped_chunks: u64,
    pub new_raw_bytes: u64,
    pub deduped_raw_bytes: u64,
    pub new_compressed_bytes: u64,
    pub duration_ms: u64,
    pub throughput_mib_per_sec: f64,
    pub dedupe_ratio: f64,
}

/// Snapshot manifest persisted under `manifests/<id>.json`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SnapshotManifest {
    pub version: u32,
    pub id: String,
    pub name: String,
    pub created_at: DateTime<Utc>,
    pub source_kind: String,
    pub source_path: String,
    pub parent_snapshot: Option<String>,
    pub logical_size: u64,
    pub image_blake3: String,
    pub chunk_min: u32,
    pub chunk_avg: u32,
    pub chunk_max: u32,
    pub zstd_level: i32,
    pub entries: Vec<ExtentEntry>,
    pub stats: BackupStats,
    pub quiesce: Option<QuiesceRecord>,
    pub virtax: Option<VirtaxPointMetadata>,
}

/// Aggregate repository statistics across all snapshots.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RepoSummary {
    pub snapshot_count: usize,
    pub unique_chunks: usize,
    pub total_logical_bytes: u64,
    pub total_data_bytes: u64,
    pub total_stored_compressed_bytes: u64,
    pub overall_reduction_ratio: f64,
}

impl ExtentEntry {
    pub fn offset(&self) -> u64 {
        match self {
            Self::Hole { offset, .. } | Self::Chunk { offset, .. } => *offset,
        }
    }

    pub fn len(&self) -> u64 {
        match self {
            Self::Hole { len, .. } | Self::Chunk { len, .. } => *len,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Reject manifests that cannot be restored safely.
///
/// Checks the schema version and requires extents to be ordered, non-overlapping,
/// nonzero, inside `logical_size`, and to cover the whole image. Chunk payload
/// lengths are checked later, when the chunk is decompressed.
pub fn validate_manifest(manifest: &SnapshotManifest) -> crate::Result<()> {
    if manifest.version != MANIFEST_VERSION {
        return Err(crate::CoreError::InvalidManifest(format!(
            "unsupported manifest version {} (expected {MANIFEST_VERSION})",
            manifest.version
        )));
    }
    if manifest.id.is_empty() {
        return Err(crate::CoreError::InvalidManifest(
            "manifest id is empty".to_owned(),
        ));
    }
    let mut expected = 0u64;
    for (i, entry) in manifest.entries.iter().enumerate() {
        let offset = entry.offset();
        let len = entry.len();
        if len == 0 {
            return Err(crate::CoreError::InvalidManifest(format!(
                "extent {i} has zero length"
            )));
        }
        if offset != expected {
            return Err(crate::CoreError::InvalidManifest(format!(
                "extent {i} starts at {offset}, expected {expected} (extents must be ordered, non-overlapping, and cover the image)"
            )));
        }
        let end = offset.checked_add(len).ok_or_else(|| {
            crate::CoreError::InvalidManifest(format!("extent {i} offset+len overflows"))
        })?;
        if end > manifest.logical_size {
            return Err(crate::CoreError::InvalidManifest(format!(
                "extent {i} ends at {end}, past logical size {}",
                manifest.logical_size
            )));
        }
        if let ExtentEntry::Chunk { blake3, .. } = entry
            && (blake3.len() != 64 || !blake3.bytes().all(|b| b.is_ascii_hexdigit()))
        {
            return Err(crate::CoreError::InvalidManifest(format!(
                "extent {i} has an invalid BLAKE3 hash"
            )));
        }
        expected = end;
    }
    if expected != manifest.logical_size {
        return Err(crate::CoreError::InvalidManifest(format!(
            "extents cover {expected} bytes, logical size is {}",
            manifest.logical_size
        )));
    }
    Ok(())
}
