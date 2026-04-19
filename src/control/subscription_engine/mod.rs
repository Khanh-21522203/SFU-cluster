//! Subscription Engine — computes and pushes subscription plans.
//!
//! Driven by Raft commit events (not gossip). Zero propagation delay
//! from state change to recompute trigger.
//!
//! See `docs/control-plane/subscription-engine.md` for full specification.

pub mod plan;
pub mod diff;
pub mod relay_demand;
pub mod push;
pub mod versioning;

use crate::types::*;
use crate::state::ClusterStateStore;
use crate::policy::client::PolicyClient;
use crate::relay::RelayManagerApi;
use std::sync::Arc;

/// What triggered the subscription recompute.
#[derive(Debug, Clone)]
pub enum SubscriptionTrigger {
    ParticipantJoined(PeerId),
    ParticipantLeft(PeerId),
    TrackAdded(TrackId),
    TrackRemoved(TrackId),
    ManualChange(PeerId),
    ParticipantMigrated(PeerId),
}

/// Subscription Engine API — consumed by the Room Manager.
#[async_trait::async_trait]
pub trait SubscriptionEngineApi: Send + Sync {
    /// Full recompute for a room (triggered by topology change).
    async fn recompute_subscriptions(
        &self,
        room_id: &RoomId,
        topology: &RoomTopology,
        trigger: SubscriptionTrigger,
    ) -> SfuResult<()>;

    /// Partial update: layer config only (no relay changes).
    async fn update_layer_hint(
        &self,
        node_id: &NodeId,
        subscriber_id: &PeerId,
        track_id: &TrackId,
        new_layer: LayerConfig,
    ) -> SfuResult<()>;
}

/// The Subscription Engine implementation.
pub struct SubscriptionEngine {
    _state_store:   Arc<dyn ClusterStateStore>,
    _policy_client: Arc<PolicyClient>,
    _relay_manager: Arc<dyn RelayManagerApi>,
    // TODO: SFU node control client pool (for pushing SubscriptionTable)
    // TODO: Trigger batch window (5 ms coalescing)
    // TODO: Per-subscriber current plan cache
    // TODO: Relay demand matrix
}

impl SubscriptionEngine {
    pub fn new(
        state_store:   Arc<dyn ClusterStateStore>,
        policy_client: Arc<PolicyClient>,
        relay_manager: Arc<dyn RelayManagerApi>,
    ) -> Self {
        Self {
            _state_store: state_store,
            _policy_client: policy_client,
            _relay_manager: relay_manager,
        }
    }
}

#[async_trait::async_trait]
impl SubscriptionEngineApi for SubscriptionEngine {
    async fn recompute_subscriptions(
        &self,
        room_id: &RoomId,
        _topology: &RoomTopology,
        trigger: SubscriptionTrigger,
    ) -> SfuResult<()> {
        tracing::info!(%room_id, ?trigger, "Recomputing subscriptions");

        // Step 1: Determine affected subscribers based on trigger type
        // TODO: ParticipantJoined → all current subscribers in room
        // TODO: ParticipantLeft → all subscribers that had tracks from this peer
        // TODO: TrackAdded/Removed → depends on policy

        // Step 2: For each affected subscriber, call SubscriptionPolicy
        // TODO: Batch policy calls for efficiency

        // Step 3: Diff against current plan
        // TODO: diff::compute_diff(&current_plan, &new_plan);

        // Step 4: Aggregate plans into per-node SubscriptionTables
        // TODO: plan::aggregate_to_tables(all_plans, topology);

        // Step 5: Push SubscriptionTable to affected SFU nodes via gRPC
        // TODO: push::push_tables(tables, &sfu_node_clients).await?;

        // Step 6: Compute relay demand diff → open/close relay streams
        // TODO: relay_demand::compute_diff(&old_demand, &new_demand);

        todo!("Implement recompute_subscriptions")
    }

    async fn update_layer_hint(
        &self,
        _node_id: &NodeId,
        _subscriber_id: &PeerId,
        _track_id: &TrackId,
        _new_layer: LayerConfig,
    ) -> SfuResult<()> {
        // Partial update: modify only the LayerConfig in the existing
        // SubscriptionTable entry. No relay changes needed.
        todo!("Implement update_layer_hint")
    }
}

// TODO: Implement Raft commit event listener (background task):
//   - Subscribe to state_store.subscribe_commits()
//   - On each RaftCommitEvent: if room-affecting → recompute
//   - Batch events within 5 ms window
