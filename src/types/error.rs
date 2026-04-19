//! Error types for the SFU Cluster Platform.
//!
//! All modules return `SfuResult<T>` from their public APIs.

use thiserror::Error;

/// Unified error type for the SFU Cluster.
#[derive(Debug, Error)]
pub enum SfuError {
    #[error("room not found: {0}")]
    RoomNotFound(String),

    #[error("node not found: {0}")]
    NodeNotFound(String),

    #[error("peer not found: {0}")]
    PeerNotFound(String),

    #[error("no capacity available — all nodes at capacity or unhealthy")]
    NoCapacity,

    #[error("room full — max_participants reached")]
    RoomFull,

    #[error("raft write failed: {0}")]
    RaftError(String),

    #[error("raft unavailable — leader election in progress")]
    RaftUnavailable,

    #[error("policy timeout after {0}ms")]
    PolicyTimeout(u64),

    #[error("policy executor unreachable")]
    PolicyUnreachable,

    #[error("policy returned invalid decision: {0}")]
    PolicyInvalid(String),

    #[error("relay connection failed to node {0}: {1}")]
    RelayError(String, String),

    #[error("relay stream stalled for SSRC {0}")]
    RelayStalled(u32),

    #[error("subscription table version conflict: have {have}, got {got}")]
    VersionConflict { have: u64, got: u64 },

    #[error("authentication failed: {0}")]
    AuthError(String),

    #[error("rate limited: {0}")]
    RateLimited(String),

    #[error("configuration error: {0}")]
    ConfigError(String),

    #[error("internal error: {0}")]
    Internal(String),
}

/// Convenience alias used throughout the codebase.
pub type SfuResult<T> = Result<T, SfuError>;
