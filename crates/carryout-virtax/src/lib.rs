//! Virtax control-API integration for Carryout using the official `virtax` Rust SDK.
//!
//! Credentials are read exclusively from environment variables (`VIRTAX_API` and
//! `VIRTAX_API_KEY`, matching `vx` and `virtax::Client::from_env`).

pub mod capture;
pub mod restore;

use thiserror::Error;

/// Errors produced by `carryout-virtax`.
#[derive(Debug, Error)]
pub enum VirtaxError {
    #[error("Virtax SDK error: {0}")]
    Sdk(#[from] virtax::Error),

    #[error("carryout-core error: {0}")]
    Core(#[from] carryout_core::CoreError),

    #[error("invalid Virtax configuration: {0}")]
    Config(String),

    #[error("point capture failed: {0}")]
    CaptureFailed(String),

    #[error("disk restore failed: {0}")]
    RestoreFailed(String),
}

pub type Result<T> = std::result::Result<T, VirtaxError>;

/// Connect to a Virtax cluster using `VIRTAX_API` and `VIRTAX_API_KEY` from the environment.
pub async fn connect_from_env() -> Result<virtax::Client> {
    if std::env::var("VIRTAX_API").map_or(true, |v| v.trim().is_empty()) {
        return Err(VirtaxError::Config(
            "VIRTAX_API environment variable is not set (example: https://api.cluster.example)"
                .to_owned(),
        ));
    }
    let client = virtax::Client::from_env().await?;
    Ok(client)
}
