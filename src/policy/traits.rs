//! The six policy traits — the customization surface of the SFU cluster.
//!
//! All traits are async, receive an immutable `PolicyContext`, and return
//! a decision struct. They must be pure (no side effects, no I/O).
//!
//! See `docs/policy/framework.md § Policy Traits`.

use crate::types::*;

/// Decides which SFU node a joining participant should be placed on.
///
/// Input: cluster snapshot, room state, joining peer info.
/// Output: target node + reason.
///
/// See `docs/policy/framework.md § PlacementPolicy`.
#[async_trait::async_trait]
pub trait PlacementPolicy: Send + Sync {
    async fn evaluate_placement(
        &self,
        context: &PolicyContext,
        peer: &PeerInfo,
    ) -> SfuResult<PlacementDecision>;
}

/// Computes subscription plans for a subscriber within a room.
///
/// Input: cluster snapshot, room state, subscriber ID.
/// Output: list of tracks to subscribe to, with priority and layer config.
///
/// See `docs/policy/framework.md § SubscriptionPolicy`.
#[async_trait::async_trait]
pub trait SubscriptionPolicy: Send + Sync {
    async fn compute_subscriptions(
        &self,
        context: &PolicyContext,
        subscriber_id: &PeerId,
    ) -> SfuResult<SubscriptionPlan>;
}

/// Recommends a simulcast layer for a subscriber based on available bandwidth.
///
/// See `docs/policy/framework.md § LayerHintPolicy`.
#[async_trait::async_trait]
pub trait LayerHintPolicy: Send + Sync {
    async fn recommend_layer(
        &self,
        context: &PolicyContext,
        subscriber_id: &PeerId,
        track_id: &TrackId,
        available_bandwidth_kbps: u32,
    ) -> SfuResult<LayerConfig>;
}

/// Evaluates whether a node needs rebalancing after a capacity trigger.
///
/// See `docs/policy/framework.md § RebalancingPolicy`.
#[async_trait::async_trait]
pub trait RebalancingPolicy: Send + Sync {
    async fn evaluate_rebalancing(
        &self,
        context: &PolicyContext,
        trigger_node: &NodeId,
        trigger: RebalancingTrigger,
    ) -> SfuResult<RebalancingDecision>;
}

/// Selects the relay path between a publisher node and subscriber node.
///
/// Platform enforces: max 3 hops (2 intermediate relays).
///
/// See `docs/policy/framework.md § CascadeRoutingPolicy`.
#[async_trait::async_trait]
pub trait CascadeRoutingPolicy: Send + Sync {
    async fn select_relay_path(
        &self,
        context: &PolicyContext,
        publisher_node: &NodeId,
        subscriber_node: &NodeId,
    ) -> SfuResult<RelayPath>;
}

/// Ranks peers for eviction when a node is over capacity.
///
/// See `docs/policy/framework.md § EvictionPolicy`.
#[async_trait::async_trait]
pub trait EvictionPolicy: Send + Sync {
    async fn rank_evictions(
        &self,
        context: &PolicyContext,
        node_id: &NodeId,
        peers: &[PeerStats],
    ) -> SfuResult<Vec<PeerId>>;
}
