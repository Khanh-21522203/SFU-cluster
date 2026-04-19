//! Concrete implementation of `ClusterStateStore`.
//!
//! `ClusterStateStoreImpl` owns a `SfuRaftClient` (strong tier, linearizable
//! writes + reads) and a `GossipCache` (hot tier, < 1 ms eventually-consistent
//! reads) and bridges both into the unified `ClusterStateStore` trait that the
//! control plane consumes.
//!
//! ## Construction
//!
//! Do not construct this directly. Use `crate::state::init()` which handles
//! the Raft + gossip bootstrap sequence and returns an
//! `Arc<dyn ClusterStateStore>`.
//!
//! See `docs/control-plane/state-store.md` for the full specification.

use crate::state::ClusterStateStore;
use crate::state::gossip::cache::GossipCache;
use crate::state::gossip::entry::GossipEntry;
use crate::state::raft::client::SfuRaftClient;
use crate::state::raft::commands::{RaftCommand, RaftResponse};
use crate::state::raft::store::RaftCommitEvent;
use crate::state::raft::store::RoomPlacement;
use crate::types::*;
use std::sync::Arc;
use tokio::sync::broadcast;

/// Concrete two-tier cluster state store.
///
/// Implements [`ClusterStateStore`] by delegating:
/// - Writes and linearizable reads -> `SfuRaftClient` (Raft strong tier).
/// - Hot-tier reads -> `GossipCache` (SWIM gossip, < 1 ms, up to 100 ms stale).
/// - Gossip publish -> `GossipCache.upsert()`.
/// - Commit subscriptions -> `SfuRaftClient.subscribe_commits()` (lock-free).
pub struct ClusterStateStoreImpl {
    raft:          Arc<SfuRaftClient>,
    gossip:        Arc<GossipCache>,
    local_node_id: NodeId,
}

impl ClusterStateStoreImpl {
    /// Construct a new store wiring the two tiers together.
    ///
    /// Both handles are cheaply cloneable `Arc`s. `local_node_id` is used
    /// as the `origin` when pushing gossip entries from this node.
    pub fn new(
        raft:          Arc<SfuRaftClient>,
        gossip:        Arc<GossipCache>,
        local_node_id: NodeId,
    ) -> Self {
        Self { raft, gossip, local_node_id }
    }

    /// Expose the gossip cache for direct operations (heartbeat sender,
    /// Raft commit handler, relay manager).
    ///
    /// Prefer the `ClusterStateStore` trait methods for normal usage.
    pub fn gossip_cache(&self) -> Arc<GossipCache> {
        Arc::clone(&self.gossip)
    }

    /// Expose the Raft client for advanced operations (metrics, raw handle).
    ///
    /// Prefer `write_command` / `get_room_placement` for normal usage.
    pub fn raft_client(&self) -> Arc<SfuRaftClient> {
        Arc::clone(&self.raft)
    }
}

#[async_trait::async_trait]
impl ClusterStateStore for ClusterStateStoreImpl {
    // -----------------------------------------------------------------------
    // Strong tier -- Raft writes
    // -----------------------------------------------------------------------

    async fn write_command(&self, cmd: RaftCommand) -> SfuResult<RaftResponse> {
        self.raft.write(cmd).await
    }

    // -----------------------------------------------------------------------
    // Strong tier -- linearizable reads
    // -----------------------------------------------------------------------

    async fn get_room_placement(
        &self,
        room_id: &RoomId,
    ) -> SfuResult<Option<RoomPlacement>> {
        self.raft.read_room_placement(room_id).await
    }

    // -----------------------------------------------------------------------
    // Hot tier -- gossip reads (eventually consistent)
    // -----------------------------------------------------------------------

    fn get_room_topology(&self, room_id: &RoomId) -> Option<RoomTopology> {
        // Deserialise snapshot from cache, then convert Instant timestamps back.
        self.gossip.get_room_topology(room_id).map(RoomTopology::from)
    }

    fn get_node_capacity(&self, node_id: &NodeId) -> Option<NodeCapacity> {
        self.gossip.get_node_capacity(node_id)
    }

    fn get_cluster_snapshot(&self) -> ClusterSnapshot {
        self.gossip.get_cluster_snapshot()
    }

    // -----------------------------------------------------------------------
    // Hot tier -- gossip writes
    // -----------------------------------------------------------------------

    fn publish_gossip(&self, _key: &str, value: GossipEntry) {
        // The key is embedded in the GossipEntry itself; `_key` is kept in the
        // trait signature for routing hints but is not used here.
        self.gossip.upsert(value);
    }

    // -----------------------------------------------------------------------
    // Commit event subscriptions
    // -----------------------------------------------------------------------

    fn subscribe_commits(&self) -> broadcast::Receiver<RaftCommitEvent> {
        // Lock-free: the sender is stored directly on SfuRaftClient.
        self.raft.subscribe_commits()
    }
}
