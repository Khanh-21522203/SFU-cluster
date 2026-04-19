//! Configuration parsing and validation.
//!
//! Loads `config.toml` into strongly-typed structs matching
//! the documented configuration sections.

pub mod sections;

pub use sections::*;

use crate::types::SfuResult;
use std::path::Path;

/// Load and validate an SFU configuration from a TOML file.
///
/// # Errors
///
/// Returns `SfuError::ConfigError` if the file cannot be read or
/// contains invalid values.
pub fn load(_path: &Path) -> SfuResult<SfuConfig> {
    // TODO: Read TOML file
    // TODO: Parse into SfuConfig
    // TODO: Validate ranges (e.g., heartbeat_interval_ms > 0)
    // TODO: Validate required fields
    todo!("Implement config loading")
}
