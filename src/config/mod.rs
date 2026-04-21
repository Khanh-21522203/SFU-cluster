//! Configuration parsing and validation.
//!
//! Loads `config.toml` into strongly-typed structs matching
//! the documented configuration sections.

pub mod sections;

pub use sections::*;

use crate::types::{SfuError, SfuResult};
use std::path::Path;


/// Load and validate an SFU configuration from a TOML file.
///
/// # Errors
///
/// Returns `SfuError::ConfigError` if the file cannot be read, cannot be
/// parsed as TOML, or fails range validation.
pub fn load(path: &Path) -> SfuResult<SfuConfig> {
    let content = std::fs::read_to_string(path).map_err(|e| {
        SfuError::ConfigError(format!("cannot read {}: {e}", path.display()))
    })?;

    let config: SfuConfig = toml::from_str(&content).map_err(|e| {
        SfuError::ConfigError(format!("parse error in {}: {e}", path.display()))
    })?;

    validate(&config)?;
    Ok(config)
}

// ---------------------------------------------------------------------------
// Validation
// ---------------------------------------------------------------------------

fn validate(cfg: &SfuConfig) -> SfuResult<()> {
    // Node
    if cfg.node.node_id.is_empty() {
        return Err(SfuError::ConfigError("node.node_id must not be empty".into()));
    }

    // ICE port range
    let (lo, hi) = cfg.ice.udp_port_range;
    if lo >= hi {
        return Err(SfuError::ConfigError(format!(
            "ice.udp_port_range: low ({lo}) must be < high ({hi})"
        )));
    }

    // Raft heartbeat must be positive
    let hb = cfg.control_plane.heartbeat_interval_ms;
    if hb == 0 {
        return Err(SfuError::ConfigError(
            "control_plane.heartbeat_interval_ms must be > 0".into(),
        ));
    }

    // Forwarding jitter buffer
    if cfg.forwarding.jitter_buffer_ms > 500 {
        return Err(SfuError::ConfigError(format!(
            "forwarding.jitter_buffer_ms ({}) is unreasonably large (max 500)",
            cfg.forwarding.jitter_buffer_ms,
        )));
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// Unit tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    fn write_temp(content: &str) -> tempfile::NamedTempFile {
        let mut f = tempfile::NamedTempFile::new().unwrap();
        f.write_all(content.as_bytes()).unwrap();
        f
    }

    #[test]
    fn missing_file_returns_config_error() {
        let err = load(Path::new("/nonexistent/path/config.toml")).unwrap_err();
        assert!(matches!(err, SfuError::ConfigError(_)));
    }

    #[test]
    fn invalid_toml_returns_config_error() {
        let f = write_temp("not = [valid toml");
        let err = load(f.path()).unwrap_err();
        assert!(matches!(err, SfuError::ConfigError(_)));
    }
}
