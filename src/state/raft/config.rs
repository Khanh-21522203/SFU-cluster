//! Storage configuration for the Raft persistence layer.
//!
//! All paths default to project-relative locations (`./data/raft/...`).
//! Override via the node's config TOML or environment variables.
//!
//! See `docs/control-plane/state-store.md § Storage`.

use std::path::PathBuf;

/// Configuration for the Raft durable storage layer.
///
/// Both the snapshot directory (Phase 1) and the redb log database path
/// (Phase 2) are controlled here so that the entire persistence layer can
/// be reconfigured from a single place.
#[derive(Debug, Clone)]
pub struct RaftStorageConfig {
    /// Directory for snapshot JSON files.
    ///
    /// Snapshots are written as `{snapshot_dir}/snapshot.json` (latest data)
    /// and `{snapshot_dir}/snapshot-meta.json` (latest metadata).
    ///
    /// Default: `./data/raft/snapshots`
    ///
    /// # Future migration
    ///
    /// The snapshot format is plain JSON for readability and debuggability.
    /// To migrate to a compact binary format (e.g. `bincode`, `postcard`),
    /// only `SfuStateMachine::to_snapshot_bytes` and `restore_from_snapshot`
    /// need to change — nothing else in this module.
    pub snapshot_dir: PathBuf,

    /// Path to the redb log database file.
    ///
    /// Stores all Raft log entries and the current vote persistently.
    ///
    /// Default: `./data/raft/raft.db`
    pub log_db_path: PathBuf,
}

impl Default for RaftStorageConfig {
    fn default() -> Self {
        Self {
            snapshot_dir: PathBuf::from("data/raft/snapshots"),
            log_db_path:  PathBuf::from("data/raft/raft.db"),
        }
    }
}

impl RaftStorageConfig {
    /// Construct from explicit paths (convenience constructor for tests /
    /// integration environments that use non-default locations).
    pub fn new(snapshot_dir: impl Into<PathBuf>, log_db_path: impl Into<PathBuf>) -> Self {
        Self {
            snapshot_dir: snapshot_dir.into(),
            log_db_path:  log_db_path.into(),
        }
    }
}
