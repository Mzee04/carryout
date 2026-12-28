//! `FastCDC` content-defined chunking, BLAKE3 hashing, and zstd compression.

use crate::Result;
use fastcdc::v2020::FastCDC;
use std::io::Cursor;

/// Configuration for content-defined chunking and compression.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChunkConfig {
    pub min_size: u32,
    pub avg_size: u32,
    pub max_size: u32,
    pub zstd_level: i32,
}

impl Default for ChunkConfig {
    fn default() -> Self {
        Self {
            min_size: 16 * 1024,  // 16 KiB
            avg_size: 64 * 1024,  // 64 KiB
            max_size: 256 * 1024, // 256 KiB
            zstd_level: 3,
        }
    }
}

/// A single content-defined chunk sliced from an extent buffer.
#[derive(Debug, Clone)]
pub struct ChunkSlice<'a> {
    pub relative_offset: usize,
    pub data: &'a [u8],
    pub blake3_hex: String,
}

/// Slice `data` into `FastCDC` content-defined chunks and compute each chunk's BLAKE3 hash.
pub fn chunk_bytes(data: &[u8], cfg: ChunkConfig) -> Vec<ChunkSlice<'_>> {
    if data.is_empty() {
        return Vec::new();
    }
    let chunker = FastCDC::new(data, cfg.min_size, cfg.avg_size, cfg.max_size);
    chunker
        .map(|c| {
            let slice = &data[c.offset..c.offset + c.length];
            let hash = blake3::hash(slice).to_hex().to_string();
            ChunkSlice {
                relative_offset: c.offset,
                data: slice,
                blake3_hex: hash,
            }
        })
        .collect()
}

/// Compress a raw chunk with zstd.
pub fn compress_chunk(raw: &[u8], level: i32) -> Result<Vec<u8>> {
    let compressed = zstd::stream::encode_all(Cursor::new(raw), level)?;
    Ok(compressed)
}

/// Decompress a zstd-compressed chunk.
pub fn decompress_chunk(compressed: &[u8]) -> Result<Vec<u8>> {
    let raw = zstd::stream::decode_all(Cursor::new(compressed))?;
    Ok(raw)
}

/// Returns true if every byte in `slice` is zero.
pub fn is_all_zero(slice: &[u8]) -> bool {
    let (prefix, aligned, suffix) = unsafe { slice.align_to::<u128>() };
    prefix.iter().all(|&b| b == 0)
        && aligned.iter().all(|&w| w == 0)
        && suffix.iter().all(|&b| b == 0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fastcdc_dedupes_shifted_data() {
        let cfg = ChunkConfig::default();
        // Build a 1 MiB deterministic pseudo-random buffer.
        let mut base = vec![0u8; 1024 * 1024];
        let mut state: u64 = 0x1234_5678_9abc_def0;
        for b in &mut base {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1);
            *b = (state >> 56) as u8;
        }
        // Insert 3,333 bytes at the front (breaks fixed-block chunking completely,
        // while FastCDC re-synchronizes after the first boundary).
        let mut shifted = vec![0x5A; 3_333];
        shifted.extend_from_slice(&base);

        let base_hashes: std::collections::HashSet<String> = chunk_bytes(&base, cfg)
            .into_iter()
            .map(|c| c.blake3_hex)
            .collect();
        let shifted_chunks = chunk_bytes(&shifted, cfg);
        let shared = shifted_chunks
            .iter()
            .filter(|c| base_hashes.contains(&c.blake3_hex))
            .count();

        assert!(
            shared >= base_hashes.len() / 2,
            "expected FastCDC to share most chunks after byte shift, shared {shared} of {}",
            base_hashes.len()
        );
    }

    #[test]
    fn zstd_roundtrip() {
        let data = b"virtax carryout backup chunk test ".repeat(1024);
        let compressed = compress_chunk(&data, 3).unwrap();
        assert!(compressed.len() < data.len());
        let restored = decompress_chunk(&compressed).unwrap();
        assert_eq!(restored, data);
    }
}
