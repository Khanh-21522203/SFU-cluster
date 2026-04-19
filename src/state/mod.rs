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
use crate::state::raft::commands::RaftCommand;
use crate::state::raft::store::RaftCommitEvent;
use crate::state::gossip::entry::GossipEntry;
use tokio::sync::broadcast;

/// Unified API for the two-tier cluster state store.
///
/// Consumed by the control plane modules (Room Manager, Subscription Engine,
/// Node Health Monitor). The data plane does NOT import this trait.
#[async_trait::async_trait]
pub trait ClusterStateStore: Send + Sync {
    // --- Strong tier (Raft) writes ---

    /// Submit a linearizable write command to the Raft cluster.
    /// Returns the version number assigned by the Raft log.
    async fn write_command(&self, cmd: RaftCommand) -> SfuResult<u64>;

    // --- Strong tier reads (linearizable) ---

    /// Read room placement from the Raft state machine (authoritative).
    async fn get_room_placement(
        &self,
        room_id: &RoomId,
    ) -> SfuResult<Option<raft::store::RoomPlacement>>;

    // --- Hot tier (Gossip) reads ---

    /// Read a room topology snapshot from the gossip cache.
    /// Returns None if no entry exists or the entry has expired.
    fn get_room_topology(&self, room_id: &RoomId) -> Option<RoomTopology>;

    /// Read a node's capacity snapshot from the gossip cache.
    fn get_node_capacity(&self, node_id: &NodeId) -> Option<NodeCapacity>;

    /// Assemble a full cluster snapshot from all gossip entries.
    fn get_cluster_snapshot(&self) -> ClusterSnapshot;

    // --- Hot tier writes ---

    /// Publish a gossip entry to the local cache and gossip protocol.
    fn publish_gossip(&self, key: &str, value: GossipEntry);

    // --- Event subscription ---

    /// Subscribe to Raft commit events (consumed by Subscription Engine).
    fn subscribe_commits(&self) -> broadcast::Receiver<RaftCommitEvent>;
}
