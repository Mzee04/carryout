//! Sparse-extent scanner using Linux `SEEK_DATA` / `SEEK_HOLE` (`lseek`).
//!
//! Virtax OCI disks default to 10 GiB+ sparse volumes where most of the address
//! space is unallocated holes. Scanning extents with `SEEK_DATA` / `SEEK_HOLE`
//! lets Carryout skip unallocated regions completely without reading gigabytes
//! of zeros through the page cache.

use crate::Result;
use std::fs::File;
use std::io::{Seek, SeekFrom, Write};
use std::path::Path;

/// A contiguous region in a file, either allocated data or an unallocated zero hole.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileExtent {
    Data { offset: u64, len: u64 },
    Hole { offset: u64, len: u64 },
}

/// Result of scanning a file's sparse layout.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SparseLayout {
    pub logical_size: u64,
    pub data_bytes: u64,
    pub hole_bytes: u64,
    pub extents: Vec<FileExtent>,
    pub used_seek_data: bool,
}

/// Scan `file` for data and hole extents using `SEEK_DATA` / `SEEK_HOLE` on Linux.
///
/// Falls back cleanly to a single `Data` extent covering the whole file if the
/// underlying filesystem or platform does not support `SEEK_DATA`/`SEEK_HOLE`.
pub fn scan_sparse_extents(file: &File) -> Result<SparseLayout> {
    let logical_size = image_size(file)?;

    // Read block devices completely and collapse zero chunks later.
    #[cfg(unix)]
    {
        use std::os::unix::fs::FileTypeExt;
        if file.metadata()?.file_type().is_block_device() {
            return Ok(SparseLayout {
                logical_size,
                data_bytes: logical_size,
                hole_bytes: 0,
                extents: if logical_size == 0 {
                    Vec::new()
                } else {
                    vec![FileExtent::Data {
                        offset: 0,
                        len: logical_size,
                    }]
                },
                used_seek_data: false,
            });
        }
    }
    if logical_size == 0 {
        return Ok(SparseLayout {
            logical_size: 0,
            data_bytes: 0,
            hole_bytes: 0,
            extents: Vec::new(),
            used_seek_data: true,
        });
    }

    #[cfg(target_os = "linux")]
    {
        use std::os::fd::AsRawFd;
        let fd = file.as_raw_fd();
        if let Some(layout) = scan_linux_seek_data(fd, logical_size)? {
            return Ok(layout);
        }
    }

    Ok(SparseLayout {
        logical_size,
        data_bytes: logical_size,
        hole_bytes: 0,
        extents: vec![FileExtent::Data {
            offset: 0,
            len: logical_size,
        }],
        used_seek_data: false,
    })
}

/// Get the size of an image, including Linux block devices, whose metadata
/// reports a length of zero.
pub fn image_size(file: &File) -> Result<u64> {
    let metadata = file.metadata()?;
    if metadata.file_type().is_file() {
        return Ok(metadata.len());
    }
    #[cfg(target_os = "linux")]
    {
        use std::os::fd::AsRawFd;
        use std::os::unix::fs::FileTypeExt;
        if metadata.file_type().is_block_device() {
            let fd = file.as_raw_fd();
            // SAFETY: fd belongs to the open file, which outlives these calls.
            let end = unsafe { libc::lseek(fd, 0, libc::SEEK_END) };
            if end < 0 {
                return Err(std::io::Error::last_os_error().into());
            }
            // SAFETY: same open file descriptor as above.
            if unsafe { libc::lseek(fd, 0, libc::SEEK_SET) } < 0 {
                return Err(std::io::Error::last_os_error().into());
            }
            return Ok(end.cast_unsigned());
        }
    }
    Err(crate::CoreError::InvalidArgument(
        "source must be a regular raw image file or a Linux block device".to_owned(),
    ))
}

#[cfg(target_os = "linux")]
fn scan_linux_seek_data(fd: std::os::fd::RawFd, logical_size: u64) -> Result<Option<SparseLayout>> {
    let mut extents = Vec::new();
    let mut cursor: u64 = 0;
    let mut data_bytes: u64 = 0;
    let mut hole_bytes: u64 = 0;

    while cursor < logical_size {
        let data_pos = unsafe { libc::lseek(fd, cursor.cast_signed(), libc::SEEK_DATA) };
        if data_pos < 0 {
            let err = std::io::Error::last_os_error();
            match err.raw_os_error() {
                Some(libc::ENXIO) => {
                    // Remainder of file from cursor..logical_size is a hole.
                    let hole_len = logical_size - cursor;
                    if hole_len > 0 {
                        extents.push(FileExtent::Hole {
                            offset: cursor,
                            len: hole_len,
                        });
                        hole_bytes += hole_len;
                    }
                    break;
                }
                Some(libc::EINVAL | libc::EOPNOTSUPP | libc::ESPIPE) => {
                    // Filesystem or descriptor does not support SEEK_DATA.
                    return Ok(None);
                }
                _ => return Err(err.into()),
            }
        }

        let data_start = (data_pos as u64).min(logical_size);
        if data_start > cursor {
            let hole_len = data_start - cursor;
            extents.push(FileExtent::Hole {
                offset: cursor,
                len: hole_len,
            });
            hole_bytes += hole_len;
        }

        let hole_pos = unsafe { libc::lseek(fd, data_start.cast_signed(), libc::SEEK_HOLE) };
        if hole_pos < 0 {
            let err = std::io::Error::last_os_error();
            match err.raw_os_error() {
                Some(libc::EINVAL | libc::EOPNOTSUPP | libc::ESPIPE) => return Ok(None),
                _ => return Err(err.into()),
            }
        }

        let data_end = (hole_pos as u64).min(logical_size);
        if data_end > data_start {
            let len = data_end - data_start;
            extents.push(FileExtent::Data {
                offset: data_start,
                len,
            });
            data_bytes += len;
        }

        cursor = data_end.max(data_start + 1);
    }

    // Reset file offset to 0 for callers.
    let _ = unsafe { libc::lseek(fd, 0, libc::SEEK_SET) };

    Ok(Some(SparseLayout {
        logical_size,
        data_bytes,
        hole_bytes,
        extents,
        used_seek_data: true,
    }))
}

/// Create a deterministic sparse raw disk image with realistic data regions and
/// unallocated holes (used by `carryout demo`, `carryout bench`, and tests).
pub fn create_synthetic_sparse_image(
    path: &Path,
    logical_size: u64,
    writes: &[(u64, &[u8])],
) -> Result<()> {
    let mut file = File::create(path)?;
    file.set_len(logical_size)?;
    for (offset, bytes) in writes {
        file.seek(SeekFrom::Start(*offset))?;
        file.write_all(bytes)?;
    }
    file.sync_all()?;
    Ok(())
}

/// Compute the BLAKE3 hash of an entire file by streaming it sequentially.
pub fn hash_file_blake3(path: &Path) -> Result<String> {
    let mut file = File::open(path)?;
    let mut hasher = blake3::Hasher::new();
    std::io::copy(&mut file, &mut hasher)?;
    Ok(hasher.finalize().to_hex().to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn detects_sparse_holes_and_data_extents() {
        let dir = tempdir().unwrap();
        let img = dir.path().join("disk.raw");
        let size = 16 * 1024 * 1024; // 16 MiB
        let block_a = vec![0xAB; 256 * 1024];
        let block_b = vec![0xCD; 512 * 1024];
        create_synthetic_sparse_image(&img, size, &[(0, &block_a), (8 * 1024 * 1024, &block_b)])
            .unwrap();

        let file = File::open(&img).unwrap();
        let layout = scan_sparse_extents(&file).unwrap();
        assert_eq!(layout.logical_size, size);
        assert_eq!(layout.data_bytes + layout.hole_bytes, size);
        #[cfg(target_os = "linux")]
        {
            assert!(layout.used_seek_data);
            assert!(
                layout.hole_bytes >= 10 * 1024 * 1024,
                "expected at least 10 MiB of sparse holes, got {}",
                layout.hole_bytes
            );
        }
    }
}
