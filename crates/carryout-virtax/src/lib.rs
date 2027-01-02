//! Virtax control-API integration for Carryout using the official `virtax` Rust SDK.
//!
//! Credentials are read exclusively from environment variables (`VIRTAX_API` and
//! `VIRTAX_API_KEY`, matching `vx` and `virtax::Client::from_env`).

pub mod capture;
pub mod export;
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
    check_env()?;
    let client = virtax::Client::from_env().await?;
    Ok(client)
}

/// Check that both Virtax environment variables are present without
/// connecting or revealing either value.
pub fn check_env() -> Result<()> {
    check_var(
        "VIRTAX_API",
        std::env::var("VIRTAX_API"),
        "(example: https://api.cluster.example)",
    )?;
    check_var(
        "VIRTAX_API_KEY",
        std::env::var("VIRTAX_API_KEY"),
        "(the API key for that Virtax cluster)",
    )
}

fn check_var(
    name: &str,
    value: std::result::Result<String, std::env::VarError>,
    hint: &str,
) -> Result<()> {
    match value {
        Ok(v) if !v.trim().is_empty() => Ok(()),
        Err(std::env::VarError::NotUnicode(_)) => Err(VirtaxError::Config(format!(
            "{name} environment variable is not valid Unicode"
        ))),
        _ => Err(VirtaxError::Config(format!(
            "{name} environment variable is not set or is empty {hint}"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_or_empty_credentials_name_the_variable() {
        for name in ["VIRTAX_API", "VIRTAX_API_KEY"] {
            for value in [
                Err(std::env::VarError::NotPresent),
                Ok(String::new()),
                Ok("  ".to_owned()),
            ] {
                let e = check_var(name, value, "").unwrap_err().to_string();
                assert!(e.contains(name), "{e}");
            }
            assert!(check_var(name, Ok("present".to_owned()), "").is_ok());
        }
    }
}
