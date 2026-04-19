//! Cluster State Store — two-tier state management.
//!
//! **Strong tier (Raft):** Linearizable writes for placement state, node
//! registration, and failure records. Uses `openraft`.
//!
//! **Hot tier (Gossip):** Eventually consistent reads for topology snapshots,
//! node capacity, and relay graphs. Uses SWIM protocol.
//!
//! See `docs/control-plane/state-store.md` for full specification.

pub mod raft;
pub mod gossip;

use crate::types::*;
use crate::state::raft::commands::{RaftCommand, RaftResponse};
use crate::state::raft::store::{RaftCommitEvent, RoomPlacement};
use crate::state::gossip::entry::GossipEntry;
use tokio::sync::broadcast;

/// Unified API for the two-tier cluster state store.
///
/// Consumed by the control plane modules (Room Manager, Subscription Engine,
/// Node Health Monitor).  The data plane does **not** import this trait.
///
/// ## Linearizability contract
///
/// - `write_command` → linearizable write; returns `RaftResponse` with the
///   log index that serves as the authoritative room version.
/// - `get_room_placement` → enforces `ensure_linearizable()` internally;
///   callers cannot accidentally read stale data.
/// - `get_room_topology` / `get_node_capacity` → hot-tier reads; may be up
///   to 100 ms stale; never used for placement decisions.
#[async_trait::async_trait]
pub trait ClusterStateStore: Send + Sync {
    // --- Strong tier (Raft) writes ---

    /// Submit a linearizable write command to the Raft cluster.
    ///
    /// Returns the full `RaftResponse` including the log index (room version)
    /// and outcome (Ok, RoomNotFound, Noop).
    async fn write_command(&self, cmd: RaftCommand) -> SfuResult<RaftResponse>;

    // --- Strong tier reads (linearizable) ---

    /// Linearizable read of room placement from the Raft state machine.
    ///
    /// Internally calls `ensure_linearizable()` before accessing local state —
    /// callers do not need to manage the linearizability barrier separately.
    async fn get_room_placement(
        &self,
        room_id: &RoomId,
    ) -> SfuResult<Option<RoomPlacement>>;

    // --- Hot tier (Gossip) reads ---

    /// Read a room topology snapshot from the gossip cache.
    ///
    /// Returns `None` if no entry exists or the entry has expired (TTL = 30 s).
    /// The control plane should fall back to `get_room_placement` on cache miss.
    fn get_room_topology(&self, room_id: &RoomId) -> Option<RoomTopology>;

    /// Read a node's capacity snapshot from the gossip cache.
    ///
    /// Returns `None` if no entry exists or the entry has expired (TTL = 5 s).
    fn get_node_capacity(&self, node_id: &NodeId) -> Option<NodeCapacity>;

    /// Assemble a full cluster snapshot from all non-expired gossip entries.
    ///
    /// Passed to the Policy Executor for placement scoring.
    fn get_cluster_snapshot(&self) -> ClusterSnapshot;

    // --- Hot tier writes ---

    /// Publish a gossip entry to the local cache and begin dissemination.
    fn publish_gossip(&self, key: &str, value: GossipEntry);

    // --- Event subscription ---

    /// Subscribe to Raft commit events.
    ///
    /// Used by the Subscription Engine to trigger recomputation on every
    /// committed placement change — zero propagation delay.
    ///
    /// ## Handling `RecvError::Lagged`
    ///
    /// If the receiver falls more than 1 024 events behind, it receives
    /// `RecvError::Lagged(n)`.  The subscriber must:
    /// 1. Log the skipped count.
    /// 2. Call `subscribe_commits()` again to get a fresh receiver.
    /// 3. Re-read the current state from `get_room_placement()` to catch up.
    fn subscribe_commits(&self) -> broadcast::Receiver<RaftCommitEvent>;
}
