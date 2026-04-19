//! PolicyClient — gRPC client with timeout enforcement and fallback.
//!
//! All policy calls go through this client, which ensures:
//! 1. Deadline: 50 ms timeout (configurable).
//! 2. Fallback: on timeout/error → last_good cache or builtin_default.
//! 3. Audit: 10% of decisions are logged for debugging.
//!
//! See `docs/policy/framework.md § PolicyClient`.

use crate::policy::defaults::*;
use crate::policy::traits::*;
use crate::types::*;
use std::time::Duration;

/// Policy client wrapping gRPC calls to the Policy Executor process.
pub struct PolicyClient {
    timeout:       Duration,
    fallback_mode: FallbackMode,
    defaults:      DefaultPolicies,
    // TODO: tonic::transport::Channel to Policy Executor
    // TODO: LastGoodCache (per policy type, 30 s TTL)
    // TODO: Audit logger (10% sampling)
}

/// What to use when the Policy Executor is unreachable or times out.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum FallbackMode {
    /// Use the last successful result (if available and < 30 s old).
    LastGood,
    /// Use the built-in default implementation.
    BuiltinDefault,
}

struct DefaultPolicies {
    placement:       DefaultPlacementPolicy,
    subscription:    DefaultSubscriptionPolicy,
    layer_hint:      DefaultLayerHintPolicy,
    rebalancing:     DefaultRebalancingPolicy,
    cascade_routing: DefaultCascadeRoutingPolicy,
    eviction:        DefaultEvictionPolicy,
}

impl PolicyClient {
    /// Connect to the Policy Executor process.
    ///
    /// # Arguments
    /// * `endpoint` — gRPC endpoint (e.g., `"http://127.0.0.1:50051"`)
    /// * `timeout_ms` — per-call deadline (default: 50 ms)
    /// * `fallback` — behavior when executor is unreachable
    pub async fn new(
        _endpoint: &str,
        timeout_ms: u64,
        fallback: FallbackMode,
    ) -> SfuResult<Self> {
        // TODO: Establish tonic gRPC channel with connection pool
        Ok(Self {
            timeout:       Duration::from_millis(timeout_ms),
            fallback_mode: fallback,
            defaults:      DefaultPolicies {
                placement:       DefaultPlacementPolicy,
                subscription:    DefaultSubscriptionPolicy,
                layer_hint:      DefaultLayerHintPolicy,
                rebalancing:     DefaultRebalancingPolicy,
                cascade_routing: DefaultCascadeRoutingPolicy,
                eviction:        DefaultEvictionPolicy,
            },
        })
    }

    /// Create a client that uses only built-in defaults (no gRPC).
    ///
    /// For testing and development.
    pub fn builtin_only() -> Self {
        Self {
            timeout:       Duration::from_millis(50),
            fallback_mode: FallbackMode::BuiltinDefault,
            defaults: DefaultPolicies {
                placement:       DefaultPlacementPolicy,
                subscription:    DefaultSubscriptionPolicy,
                layer_hint:      DefaultLayerHintPolicy,
                rebalancing:     DefaultRebalancingPolicy,
                cascade_routing: DefaultCascadeRoutingPolicy,
                eviction:        DefaultEvictionPolicy,
            },
        }
    }

    /// Call PlacementPolicy with timeout and fallback.
    pub async fn evaluate_placement(
        &self,
        context: &PolicyContext,
        peer: &PeerInfo,
    ) -> SfuResult<PlacementDecision> {
        // TODO: Try gRPC call with self.timeout deadline
        // TODO: On timeout → use fallback (last_good or builtin)
        // TODO: On success → update last_good cache
        // TODO: Emit tracing span: policy.placement
        // TODO: Record metrics: sfu_policy_call_ms, sfu_policy_call_total

        // Fallback to default
        self.defaults.placement.evaluate_placement(context, peer).await
    }

    /// Call SubscriptionPolicy with timeout and fallback.
    pub async fn compute_subscriptions(
        &self,
        context: &PolicyContext,
        subscriber_id: &PeerId,
    ) -> SfuResult<SubscriptionPlan> {
        self.defaults.subscription.compute_subscriptions(context, subscriber_id).await
    }

    /// Call LayerHintPolicy with timeout and fallback.
    pub async fn recommend_layer(
        &self,
        context: &PolicyContext,
        subscriber_id: &PeerId,
        track_id: &TrackId,
        available_bandwidth_kbps: u32,
    ) -> SfuResult<LayerConfig> {
        self.defaults.layer_hint.recommend_layer(
            context, subscriber_id, track_id, available_bandwidth_kbps
        ).await
    }

    /// Call RebalancingPolicy with timeout and fallback.
    pub async fn evaluate_rebalancing(
        &self,
        context: &PolicyContext,
        trigger_node: &NodeId,
        trigger: RebalancingTrigger,
    ) -> SfuResult<RebalancingDecision> {
        self.defaults.rebalancing.evaluate_rebalancing(context, trigger_node, trigger).await
    }

    /// Call CascadeRoutingPolicy with timeout and fallback.
    pub async fn select_relay_path(
        &self,
        context: &PolicyContext,
        publisher_node: &NodeId,
        subscriber_node: &NodeId,
    ) -> SfuResult<RelayPath> {
        self.defaults.cascade_routing.select_relay_path(
            context, publisher_node, subscriber_node
        ).await
    }

    /// Call EvictionPolicy with timeout and fallback.
    pub async fn rank_evictions(
        &self,
        context: &PolicyContext,
        node_id: &NodeId,
        peers: &[PeerStats],
    ) -> SfuResult<Vec<PeerId>> {
        self.defaults.eviction.rank_evictions(context, node_id, peers).await
    }
}
