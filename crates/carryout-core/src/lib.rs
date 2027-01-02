//! Core engine for Carryout: sparse-extent reading, `FastCDC` + BLAKE3 + zstd
//! content-addressed storage with cross-fork deduplication, quiesce hooks, and
//! streaming HTTP/1.1 restore for Virtax `disk from-url`.

pub mod chunker;
pub mod manifest;
pub mod quiesce;
pub mod server;
pub mod sparse;
pub mod store;

use thiserror::Error;

/// Errors produced by `carryout-core`.
#[derive(Debug, Error)]
pub enum CoreError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("JSON serialization error: {0}")]
    Json(#[from] serde_json::Error),

    #[error("snapshot not found: {0}")]
    SnapshotNotFound(String),

    #[error("chunk missing from store: {0}")]
    ChunkMissing(String),

    #[error("chunk hash mismatch for {expected}: got {actual}")]
    ChunkCorrupted { expected: String, actual: String },

    #[error("full-image hash mismatch: expected {expected}, got {actual}")]
    ImageCorrupted { expected: String, actual: String },

    #[error("quiesce hook failed: {0}")]
    QuiesceFailed(String),

    #[error("invalid argument: {0}")]
    InvalidArgument(String),

    #[error("invalid manifest: {0}")]
    InvalidManifest(String),

    #[error("interrupted: {0}")]
    Interrupted(String),

    #[error("HTTP restore server error: {0}")]
    Server(String),
}

pub type Result<T> = std::result::Result<T, CoreError>;
