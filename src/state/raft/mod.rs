//! Raft consensus tier — linearizable writes for the cluster.
//!
//! Uses `openraft` to manage leader election, log replication, and
//! membership changes. Application-specific components:
//! - `RaftCommand` / `RaftResponse` — the log entry payload and response
//! - `SfuStateMachine` — applies commands to in-memory cluster state
//! - `SfuStateMachineWrapper` — openraft `RaftStateMachine` trait impl (Phase 1: disk snapshots)
//! - `RedbRaftLogStore` — durable log backed by `redb` (Phase 2)
//! - `SfuRaftNetworkFactory` — tonic gRPC transport (Phase 3)
//! - `SfuRaftClient` — control-plane write/read API
//! - `RaftStorageConfig` — configures snapshot dir and log DB path

pub mod commands;
pub mod config;
pub mod store;
pub mod client;
pub mod log_store;
pub mod network;

use commands::{RaftCommand, RaftResponse};

// ---------------------------------------------------------------------------
// openraft type configuration
// ---------------------------------------------------------------------------

/// Declare the openraft TypeConfig for our SFU cluster.
///
/// - `D` (AppData): `RaftCommand` — the log entry payload.
/// - `R` (AppDataResponse): `RaftResponse` — returned after apply.
/// - `NodeId`: `u64` — compact numeric Raft node identifier.
///   **Not** the same as `crate::types::NodeId` (a String).
///   Mapping: the control plane assigns a stable `u64` to each Raft
///   participant node at `RegisterNode` time and stores it alongside
///   the `String` NodeId in `node/registry/{node_id}`.
/// - `LeaderId`: uses the openraft standard leader-id (term + node_id).
///   Required explicitly in 0.10.x because the alpha removed the default.
/// - `Node`: `openraft::BasicNode` (default) — stores the gRPC address.
/// - `SnapshotData`: `std::io::Cursor<Vec<u8>>` — JSON snapshot bytes.
openraft::declare_raft_types!(
    pub SfuTypeConfig:
        D            = RaftCommand,
        R            = RaftResponse,
        NodeId       = u64,
        LeaderId     = openraft::impls::leader_id_std::LeaderId<u64, u64>,
        SnapshotData = std::io::Cursor<Vec<u8>>,
);

/// Convenience type aliases for our Raft TypeConfig.
pub type SfuRaft   = openraft::Raft<SfuTypeConfig, store::SfuStateMachineWrapper>;
pub type LogEntry  = openraft::type_config::alias::EntryOf<SfuTypeConfig>;
pub type RaftError = openraft::error::RaftError<SfuTypeConfig>;
