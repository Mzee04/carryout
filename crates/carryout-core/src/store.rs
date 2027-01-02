//! Content-addressed repository store for Carryout snapshots and chunks.

use crate::chunker::{ChunkConfig, chunk_bytes, compress_chunk, decompress_chunk, is_all_zero};
use crate::manifest::{
    BackupStats, ExtentEntry, MANIFEST_VERSION, QuiesceRecord, RepoSummary, SnapshotManifest,
    VirtaxPointMetadata, validate_manifest,
};
use crate::sparse::{FileExtent, hash_file_blake3, scan_sparse_extents};
use crate::{CoreError, Result};
use chrono::Utc;
use std::collections::HashSet;
use std::fs::{self, File};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

/// Window size for reading large data extents without holding huge disks in RAM.
const READ_WINDOW_BYTES: usize = 16 * 1024 * 1024; // 16 MiB
/// Reusable zero buffer size for updating the full-image BLAKE3 hasher over holes.
const ZERO_BUF_SIZE: usize = 64 * 1024;

/// Options for backing up a local disk image or block file into a `RepoStore`.
#[derive(Debug, Clone)]
pub struct BackupOptions {
    pub name: String,
    pub source_kind: String,
    pub parent_snapshot: Option<String>,
    pub chunk_config: ChunkConfig,
    pub quiesce: Option<QuiesceRecord>,
    pub virtax: Option<VirtaxPointMetadata>,
}

impl Default for BackupOptions {
    fn default() -> Self {
        Self {
            name: "snapshot".to_owned(),
            source_kind: "local-sparse".to_owned(),
            parent_snapshot: None,
            chunk_config: ChunkConfig::default(),
            quiesce: None,
            virtax: None,
        }
    }
}

/// Result of verifying a snapshot's integrity in the store.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifyReport {
    pub snapshot_id: String,
    pub total_chunks: usize,
    pub unique_chunks_verified: usize,
    pub logical_size: u64,
    pub image_blake3: String,
    pub ok: bool,
}

struct ChunkStatsMut<'a> {
    new_chunks: &'a mut u64,
    deduped_chunks: &'a mut u64,
    new_raw_bytes: &'a mut u64,
    deduped_raw_bytes: &'a mut u64,
    new_compressed_bytes: &'a mut u64,
}

/// On-disk content-addressed repository store.
///
/// Layout:
/// ```text
/// <root>/
///   chunks/<hh>/<blake3_hex>.zst
///   manifests/<snapshot_id>.json
/// ```
#[derive(Debug, Clone)]
pub struct RepoStore {
    root: PathBuf,
}

impl RepoStore {
    /// Open or initialize a Carryout repository at `root`.
    pub fn open(root: impl Into<PathBuf>) -> Result<Self> {
        let root = root.into();
        for dir in [&root, &root.join("chunks"), &root.join("manifests")] {
            create_private_dir(dir)?;
        }
        Ok(Self { root })
    }

    /// Open an existing repository without creating one for a mistyped path.
    pub fn open_existing(root: impl Into<PathBuf>) -> Result<Self> {
        let root = root.into();
        if !root.join("chunks").is_dir() || !root.join("manifests").is_dir() {
            return Err(CoreError::InvalidArgument(format!(
                "{} is not an existing Carryout repository",
                root.display()
            )));
        }
        Ok(Self { root })
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn chunk_path(&self, blake3_hex: &str) -> PathBuf {
        let prefix = blake3_hex.get(..2).unwrap_or("invalid");
        self.root
            .join("chunks")
            .join(prefix)
            .join(format!("{blake3_hex}.zst"))
    }

    pub fn manifest_path(&self, snapshot_id: &str) -> PathBuf {
        self.root
            .join("manifests")
            .join(format!("{snapshot_id}.json"))
    }

    pub fn manifest_zst_path(&self, snapshot_id: &str) -> PathBuf {
        self.root
            .join("manifests")
            .join(format!("{snapshot_id}.json.zst"))
    }

    /// Back up a sparse raw disk image at `source` into the repository.
    pub fn backup_file(&self, source: &Path, opts: BackupOptions) -> Result<SnapshotManifest> {
        self.backup_file_cancellable(source, opts, None)
    }

    /// Same as [`Self::backup_file`], but stops between chunks when `cancel` is set.
    pub fn backup_file_cancellable(
        &self,
        source: &Path,
        opts: BackupOptions,
        cancel: Option<&AtomicBool>,
    ) -> Result<SnapshotManifest> {
        let started = Instant::now();
        check_zstd_level(opts.chunk_config.zstd_level)?;
        let mut file = File::open(source).map_err(|e| {
            CoreError::Io(std::io::Error::new(
                e.kind(),
                format!("{}: {e}", source.display()),
            ))
        })?;
        let before = file.metadata()?;
        let layout = scan_sparse_extents(&file)?;

        let mut entries: Vec<ExtentEntry> = Vec::new();
        let mut image_hasher = blake3::Hasher::new();
        let zero_buf = vec![0u8; ZERO_BUF_SIZE];

        let mut total_chunks: u64 = 0;
        let mut new_chunks: u64 = 0;
        let mut deduped_chunks: u64 = 0;
        let mut new_raw_bytes: u64 = 0;
        let mut deduped_raw_bytes: u64 = 0;
        let mut new_compressed_bytes: u64 = 0;
        let mut effective_hole_bytes: u64 = 0;
        let mut effective_data_bytes: u64 = 0;

        for extent in &layout.extents {
            match *extent {
                FileExtent::Hole { offset, len } => {
                    hash_zeros(&mut image_hasher, len, &zero_buf);
                    push_hole(&mut entries, offset, len);
                    effective_hole_bytes += len;
                }
                FileExtent::Data { offset, len } => {
                    file.seek(SeekFrom::Start(offset))?;
                    let mut remaining = len;
                    let mut cur_offset = offset;
                    let mut buf = Vec::new();

                    while remaining > 0 {
                        let to_read = (remaining as usize).min(READ_WINDOW_BYTES);
                        buf.resize(to_read, 0);
                        file.read_exact(&mut buf)?;
                        image_hasher.update(&buf);

                        for chunk in chunk_bytes(&buf, opts.chunk_config) {
                            let chunk_offset = cur_offset + chunk.relative_offset as u64;
                            let chunk_len = chunk.data.len() as u64;

                            // Collapse all-zero chunks into holes for extra savings even on
                            // filesystems where sparse punching wasn't used.
                            if is_all_zero(chunk.data) {
                                push_hole(&mut entries, chunk_offset, chunk_len);
                                effective_hole_bytes += chunk_len;
                                continue;
                            }

                            effective_data_bytes += chunk_len;
                            total_chunks += 1;

                            if cancel.is_some_and(|flag| flag.load(Ordering::Relaxed)) {
                                return Err(CoreError::Interrupted("backup cancelled".to_owned()));
                            }

                            let compressed_len = self.store_or_reuse_chunk(
                                chunk.data,
                                &chunk.blake3_hex,
                                opts.chunk_config.zstd_level,
                                &mut ChunkStatsMut {
                                    new_chunks: &mut new_chunks,
                                    deduped_chunks: &mut deduped_chunks,
                                    new_raw_bytes: &mut new_raw_bytes,
                                    deduped_raw_bytes: &mut deduped_raw_bytes,
                                    new_compressed_bytes: &mut new_compressed_bytes,
                                },
                                chunk_len,
                            )?;

                            entries.push(ExtentEntry::Chunk {
                                offset: chunk_offset,
                                len: chunk_len,
                                blake3: chunk.blake3_hex,
                                compressed_len,
                            });
                        }

                        cur_offset += to_read as u64;
                        remaining -= to_read as u64;
                    }
                }
            }
        }

        if before.file_type().is_file() {
            let after = file.metadata()?;
            if before.len() != after.len() || before.modified()? != after.modified()? {
                return Err(CoreError::InvalidArgument(format!(
                    "{} changed during backup; no snapshot was saved",
                    source.display()
                )));
            }
        }

        let duration_ms = started.elapsed().as_millis().max(1) as u64;
        let duration_secs = duration_ms as f64 / 1000.0;
        let throughput_mib_per_sec =
            (layout.logical_size as f64 / (1024.0 * 1024.0)) / duration_secs;
        let dedupe_ratio = if new_raw_bytes == 0 {
            1.0
        } else {
            effective_data_bytes as f64 / new_raw_bytes as f64
        };

        let image_blake3 = image_hasher.finalize().to_hex().to_string();
        let created_at = Utc::now();
        let id = format!(
            "snp_{}_{}",
            created_at.format("%Y%m%dT%H%M%S%9fZ"),
            &image_blake3[..12]
        );

        let manifest = SnapshotManifest {
            version: MANIFEST_VERSION,
            id: id.clone(),
            name: opts.name,
            created_at,
            source_kind: opts.source_kind,
            source_path: source.display().to_string(),
            parent_snapshot: opts.parent_snapshot,
            logical_size: layout.logical_size,
            image_blake3,
            chunk_min: opts.chunk_config.min_size,
            chunk_avg: opts.chunk_config.avg_size,
            chunk_max: opts.chunk_config.max_size,
            zstd_level: opts.chunk_config.zstd_level,
            entries,
            stats: BackupStats {
                logical_bytes: layout.logical_size,
                data_extent_bytes: effective_data_bytes,
                hole_bytes: effective_hole_bytes,
                total_chunks,
                new_chunks,
                deduped_chunks,
                new_raw_bytes,
                deduped_raw_bytes,
                new_compressed_bytes,
                duration_ms,
                throughput_mib_per_sec,
                dedupe_ratio,
            },
            quiesce: opts.quiesce,
            virtax: opts.virtax,
        };

        self.save_manifest(&manifest)?;
        Ok(manifest)
    }

    fn store_or_reuse_chunk(
        &self,
        data: &[u8],
        blake3_hex: &str,
        zstd_level: i32,
        stats: &mut ChunkStatsMut<'_>,
        chunk_len: u64,
    ) -> Result<u64> {
        let path = self.chunk_path(blake3_hex);
        if path.exists() {
            match self.read_chunk(blake3_hex) {
                Ok(existing) if existing == data => {
                    *stats.deduped_chunks += 1;
                    *stats.deduped_raw_bytes += chunk_len;
                    return Ok(fs::metadata(&path)?.len());
                }
                Ok(_) | Err(_) => {
                    // Damaged or mismatched chunk: rewrite it from the live bytes.
                }
            }
        }
        let compressed = compress_chunk(data, zstd_level)?;
        let clen = compressed.len() as u64;
        self.write_chunk_checked(&path, &compressed, blake3_hex, data)?;
        *stats.new_chunks += 1;
        *stats.new_raw_bytes += chunk_len;
        *stats.new_compressed_bytes += clen;
        Ok(clen)
    }

    fn write_chunk_checked(
        &self,
        path: &Path,
        compressed: &[u8],
        blake3_hex: &str,
        expected: &[u8],
    ) -> Result<()> {
        match write_private_atomic_noclobber(path, compressed) {
            Ok(()) => Ok(()),
            Err(CoreError::Io(e)) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                match self.read_chunk(blake3_hex) {
                    Ok(existing) if existing == expected => Ok(()),
                    _ => write_private_atomic(path, compressed),
                }
            }
            Err(e) => Err(e),
        }
    }

    fn save_manifest(&self, manifest: &SnapshotManifest) -> Result<()> {
        let path = self.manifest_zst_path(&manifest.id);
        let json = serde_json::to_vec(manifest)?;
        let compressed = zstd::stream::encode_all(std::io::Cursor::new(json), 3)?;
        write_private_atomic(&path, &compressed)?;
        let legacy = self.manifest_path(&manifest.id);
        if legacy.exists() {
            fs::remove_file(legacy)?;
        }
        Ok(())
    }

    /// Add the completed local quiesce record to a newly stored snapshot.
    pub fn record_quiesce(
        &self,
        manifest: &mut SnapshotManifest,
        record: QuiesceRecord,
    ) -> Result<()> {
        manifest.quiesce = Some(record);
        self.save_manifest(manifest)
    }

    /// Remove the manifest of a snapshot that could not be completed.
    pub fn discard_snapshot(&self, id: &str) -> Result<()> {
        let json = self.manifest_path(id);
        let zst = self.manifest_zst_path(id);
        if json.exists() {
            fs::remove_file(json)?;
        }
        if zst.exists() {
            fs::remove_file(zst)?;
        }
        Ok(())
    }

    fn parse_manifest_file(path: &Path) -> Result<SnapshotManifest> {
        let bytes = fs::read(path).map_err(|e| {
            CoreError::Io(std::io::Error::new(
                e.kind(),
                format!("{}: {e}", path.display()),
            ))
        })?;
        let json = if path
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n.ends_with(".json.zst"))
        {
            zstd::stream::decode_all(std::io::Cursor::new(bytes))
                .map_err(|e| CoreError::InvalidManifest(format!("{}: {e}", path.display())))?
        } else {
            bytes
        };
        let manifest: SnapshotManifest = serde_json::from_slice(&json)
            .map_err(|e| CoreError::InvalidManifest(format!("{}: {e}", path.display())))?;
        validate_manifest(&manifest)
            .map_err(|e| CoreError::InvalidManifest(format!("{}: {e}", path.display())))?;
        Ok(manifest)
    }

    fn find_manifest_file(&self, snapshot_id: &str) -> Option<PathBuf> {
        let zst = self.manifest_zst_path(snapshot_id);
        if zst.exists() {
            return Some(zst);
        }
        let json = self.manifest_path(snapshot_id);
        json.exists().then_some(json)
    }

    /// Load a snapshot manifest by id (or by snapshot name).
    ///
    /// When several snapshots share a name, the newest one is returned.
    pub fn load_manifest(&self, id_or_name: &str) -> Result<SnapshotManifest> {
        if let Some(direct) = self.find_manifest_file(id_or_name) {
            return Self::parse_manifest_file(&direct);
        }
        let snapshots = self.list_snapshots()?;
        let name_matches: Vec<&SnapshotManifest> =
            snapshots.iter().filter(|m| m.name == id_or_name).collect();
        if let Some(newest) = name_matches.first() {
            return Ok((*newest).clone());
        }
        let prefix_matches: Vec<&SnapshotManifest> = snapshots
            .iter()
            .filter(|m| m.id.starts_with(id_or_name))
            .collect();
        match prefix_matches.as_slice() {
            [one] => Ok((*one).clone()),
            [] => Err(CoreError::SnapshotNotFound(id_or_name.to_owned())),
            many => {
                let ids: Vec<&str> = many.iter().map(|m| m.id.as_str()).collect();
                Err(CoreError::InvalidArgument(format!(
                    "snapshot prefix '{id_or_name}' matches multiple IDs: {}",
                    ids.join(", ")
                )))
            }
        }
    }

    /// List all snapshots sorted newest-first.
    ///
    /// A damaged manifest is skipped with a warning that names the file, so one
    /// bad file cannot hide every other snapshot.
    pub fn list_snapshots(&self) -> Result<Vec<SnapshotManifest>> {
        let dir = self.root.join("manifests");
        let mut out = Vec::new();
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let path = entry.path();
            let name = path.file_name().and_then(|s| s.to_str()).unwrap_or("");
            if Path::new(name).extension().is_some_and(|ext| {
                ext.eq_ignore_ascii_case("json") || ext.eq_ignore_ascii_case("zst")
            }) {
                match Self::parse_manifest_file(&path) {
                    Ok(manifest) => out.push(manifest),
                    Err(e) => {
                        eprintln!("warning: skipping damaged manifest {}: {e}", path.display());
                    }
                }
            }
        }
        out.sort_by_key(|a| std::cmp::Reverse(a.created_at));
        Ok(out)
    }

    /// Read, decompress, and BLAKE3-verify a single chunk from the store.
    pub fn read_chunk(&self, blake3_hex: &str) -> Result<Vec<u8>> {
        let path = self.chunk_path(blake3_hex);
        if !path.exists() {
            return Err(CoreError::ChunkMissing(blake3_hex.to_owned()));
        }
        let compressed = fs::read(path)?;
        let raw = decompress_chunk(&compressed)?;
        let actual = blake3::hash(&raw).to_hex().to_string();
        if actual != blake3_hex {
            return Err(CoreError::ChunkCorrupted {
                expected: blake3_hex.to_owned(),
                actual,
            });
        }
        Ok(raw)
    }

    /// Restore a snapshot to a local sparse raw file at `dest`, preserving holes
    /// via `set_len` + `seek`, and optionally verifying the restored image hash.
    pub fn restore_to_file(
        &self,
        snapshot_id: &str,
        dest: &Path,
        verify_full_hash: bool,
    ) -> Result<SnapshotManifest> {
        let manifest = self.load_manifest(snapshot_id)?;
        validate_manifest(&manifest)?;
        let exists_error = || {
            CoreError::InvalidArgument(format!(
                "restore destination {} already exists; choose a new output path",
                dest.display()
            ))
        };
        match fs::symlink_metadata(dest) {
            Ok(_) => return Err(exists_error()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        let parent = match dest.parent() {
            Some(p) if !p.as_os_str().is_empty() => p,
            _ => Path::new("."),
        };
        fs::create_dir_all(parent)?;
        let mut temp = tempfile::NamedTempFile::new_in(parent)?;
        let file = temp.as_file_mut();
        file.set_len(manifest.logical_size)?;

        for entry in &manifest.entries {
            match entry {
                ExtentEntry::Hole { .. } => {
                    // Sparse file already reads as zero over unallocated holes.
                }
                ExtentEntry::Chunk {
                    offset,
                    len,
                    blake3,
                    ..
                } => {
                    let raw = self.read_chunk(blake3)?;
                    if raw.len() as u64 != *len {
                        return Err(CoreError::ChunkCorrupted {
                            expected: format!("len={len}"),
                            actual: format!("len={}", raw.len()),
                        });
                    }
                    let end = offset.checked_add(*len).ok_or_else(|| {
                        CoreError::InvalidManifest(format!(
                            "chunk offset {offset} + len {len} overflows"
                        ))
                    })?;
                    if end > manifest.logical_size {
                        return Err(CoreError::InvalidManifest(format!(
                            "chunk at {offset} ends at {end}, past logical size {}",
                            manifest.logical_size
                        )));
                    }
                    file.seek(SeekFrom::Start(*offset))?;
                    file.write_all(&raw)?;
                }
            }
        }
        file.sync_all()?;

        if verify_full_hash {
            let actual = hash_file_blake3(temp.path())?;
            if actual != manifest.image_blake3 {
                return Err(CoreError::ImageCorrupted {
                    expected: manifest.image_blake3,
                    actual,
                });
            }
        }

        temp.persist_noclobber(dest).map_err(|e| {
            if e.error.kind() == std::io::ErrorKind::AlreadyExists {
                exists_error()
            } else {
                CoreError::Io(e.error)
            }
        })?;

        Ok(manifest)
    }

    /// Verify every chunk referenced by `snapshot_id` and recompute the full-image BLAKE3 hash.
    pub fn verify_snapshot(&self, snapshot_id: &str) -> Result<VerifyReport> {
        let manifest = self.load_manifest(snapshot_id)?;
        validate_manifest(&manifest)?;
        let mut seen = HashSet::new();
        let mut total_chunks = 0usize;
        let mut image_hasher = blake3::Hasher::new();
        let zero_buf = vec![0u8; ZERO_BUF_SIZE];

        for entry in &manifest.entries {
            match entry {
                ExtentEntry::Hole { len, .. } => {
                    hash_zeros(&mut image_hasher, *len, &zero_buf);
                }
                ExtentEntry::Chunk { blake3, len, .. } => {
                    total_chunks += 1;
                    let raw = self.read_chunk(blake3)?;
                    if raw.len() as u64 != *len {
                        return Err(CoreError::ChunkCorrupted {
                            expected: format!("len={len}"),
                            actual: format!("len={}", raw.len()),
                        });
                    }
                    image_hasher.update(&raw);
                    seen.insert(blake3.clone());
                }
            }
        }

        let actual = image_hasher.finalize().to_hex().to_string();
        if actual != manifest.image_blake3 {
            return Err(CoreError::ImageCorrupted {
                expected: manifest.image_blake3,
                actual,
            });
        }

        Ok(VerifyReport {
            snapshot_id: manifest.id,
            total_chunks,
            unique_chunks_verified: seen.len(),
            logical_size: manifest.logical_size,
            image_blake3: actual,
            ok: true,
        })
    }

    /// Compute aggregate storage and deduplication statistics for the whole repository.
    pub fn summary(&self) -> Result<RepoSummary> {
        let snapshots = self.list_snapshots()?;
        let mut total_logical_bytes = 0u64;
        let mut total_data_bytes = 0u64;
        let mut unique_hashes = HashSet::new();
        let mut total_stored_compressed_bytes = 0u64;

        for s in &snapshots {
            total_logical_bytes += s.logical_size;
            total_data_bytes += s.stats.data_extent_bytes;
            for e in &s.entries {
                if let ExtentEntry::Chunk {
                    blake3,
                    compressed_len,
                    ..
                } = e
                    && unique_hashes.insert(blake3.clone())
                {
                    total_stored_compressed_bytes += *compressed_len;
                }
            }
        }

        let overall_reduction_ratio = if total_stored_compressed_bytes == 0 {
            1.0
        } else {
            total_logical_bytes as f64 / total_stored_compressed_bytes as f64
        };

        Ok(RepoSummary {
            snapshot_count: snapshots.len(),
            unique_chunks: unique_hashes.len(),
            total_logical_bytes,
            total_data_bytes,
            total_stored_compressed_bytes,
            overall_reduction_ratio,
        })
    }
}

fn push_hole(entries: &mut Vec<ExtentEntry>, offset: u64, len: u64) {
    if len == 0 {
        return;
    }
    if let Some(ExtentEntry::Hole {
        offset: prev_off,
        len: prev_len,
    }) = entries.last_mut()
        && *prev_off + *prev_len == offset
    {
        *prev_len += len;
        return;
    }
    entries.push(ExtentEntry::Hole { offset, len });
}

fn hash_zeros(hasher: &mut blake3::Hasher, mut remaining: u64, zero_buf: &[u8]) {
    while remaining > 0 {
        let n = (remaining as usize).min(zero_buf.len());
        hasher.update(&zero_buf[..n]);
        remaining -= n as u64;
    }
}

/// Check that a compression level is in the supported range.
pub fn check_zstd_level(level: i32) -> Result<()> {
    if (1..=19).contains(&level) {
        Ok(())
    } else {
        Err(CoreError::InvalidArgument(format!(
            "zstd level must be between 1 and 19, got {level}"
        )))
    }
}

fn create_private_dir(dir: &Path) -> Result<()> {
    let mut builder = fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(dir)?;
    Ok(())
}

fn write_private_atomic(path: &Path, data: &[u8]) -> Result<()> {
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    create_private_dir(parent)?;
    let mut tmp = tempfile::NamedTempFile::new_in(parent)?;
    tmp.write_all(data)?;
    tmp.as_file().sync_all()?;
    tmp.persist(path).map_err(|e| CoreError::Io(e.error))?;
    Ok(())
}

fn write_private_atomic_noclobber(path: &Path, data: &[u8]) -> Result<()> {
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    create_private_dir(parent)?;
    let mut tmp = tempfile::NamedTempFile::new_in(parent)?;
    tmp.write_all(data)?;
    tmp.as_file().sync_all()?;
    tmp.persist_noclobber(path)
        .map_err(|e| CoreError::Io(e.error))?;
    Ok(())
}

/// Return the byte size of a regular image file or a Linux block device.
pub fn source_size(source: &Path) -> Result<u64> {
    let file = File::open(source).map_err(|e| {
        CoreError::Io(std::io::Error::new(
            e.kind(),
            format!("{}: {e}", source.display()),
        ))
    })?;
    crate::sparse::image_size(&file)
}
