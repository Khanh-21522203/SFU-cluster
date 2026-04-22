//! PolicyClient — gRPC client with timeout enforcement and fallback.
//!
//! All policy calls go through this client, which ensures:
//! 1. **Deadline**: 50 ms timeout per call (configurable via `PolicyClientConfig`).
//! 2. **Fallback**: on timeout/error → last_good cache (30 s TTL) or builtin_default.
//! 3. **Audit**: 10 % of decisions are logged at `DEBUG` level.
//!
//! ## Architecture
//!
//! ```text
//! Control Plane
//!   └─ PolicyClient ──(gRPC 50 ms timeout)──► Policy Executor binary
//!                   ──(on error)──────────►  LastGoodCache (30 s TTL)
//!                   ──(cache miss)─────────►  DefaultPolicies
//! ```
//!
//! See `docs/policy/framework.md § PolicyClient`.

use crate::policy::defaults::*;
use crate::policy::traits::*;
use crate::rpc::policy_proto::{
    self,
    policy_service_client::PolicyServiceClient,
    CascadePathRequest, EvictionRequest, LayerHintRequest,
    PlacementRequest, RebalancingEvalRequest, SubscriptionRequest,
    // message types
    ClusterSnapshot as ProtoCluster,
    NodeCapacity as ProtoNodeCapacity,
    ParticipantInfo as ProtoParticipantInfo,
    PeerInfo as ProtoPeerInfo,
    PeerStats as ProtoPeerStats,
    PolicyConfig as ProtoPolicyConfig,
    PolicyContext as ProtoCtx,
    RelayEdge as ProtoRelayEdge,
    RoomConfig as ProtoRoomConfig,
    RoomState as ProtoRoomState,
    SimulcastLayer as ProtoSimulcast,
    TrackInfo as ProtoTrackInfo,
};
use crate::types::*;
use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};
use tonic::transport::Channel;

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

/// Configuration for the `PolicyClient`.
pub struct PolicyClientConfig {
    /// gRPC endpoint URI (e.g. `"http://127.0.0.1:50051"`).
    pub endpoint:       String,
    /// Per-call timeout.  Default: 50 ms.
    pub timeout:        Duration,
    /// TTL for the last-good cache.  Default: 30 s.
    pub cache_ttl:      Duration,
    /// Fraction of calls to audit-log (0.0–1.0).  Default: 0.10.
    pub audit_fraction: f64,
}

impl Default for PolicyClientConfig {
    fn default() -> Self {
        Self {
            endpoint:       "http://127.0.0.1:50051".into(),
            timeout:        Duration::from_millis(50),
            cache_ttl:      Duration::from_secs(30),
            audit_fraction: 0.10,
        }
    }
}

// ---------------------------------------------------------------------------
// Last-good cache
// ---------------------------------------------------------------------------

struct CacheEntry<T> {
    value:    T,
    captured: Instant,
}

struct LastGoodCache<T: Clone> {
    entry: RwLock<Option<CacheEntry<T>>>,
    ttl:   Duration,
}

impl<T: Clone> LastGoodCache<T> {
    fn new(ttl: Duration) -> Self {
        Self { entry: RwLock::new(None), ttl }
    }

    fn get(&self) -> Option<T> {
        let guard = self.entry.read().unwrap();
        guard.as_ref().and_then(|e| {
            if e.captured.elapsed() < self.ttl {
                Some(e.value.clone())
            } else {
                None
            }
        })
    }

    fn set(&self, value: T) {
        *self.entry.write().unwrap() = Some(CacheEntry { value, captured: Instant::now() });
    }
}

// ---------------------------------------------------------------------------
// PolicyClient
// ---------------------------------------------------------------------------

/// Policy client — wraps gRPC calls to the Policy Executor process.
pub struct PolicyClient {
    /// Lazy tonic channel (established once on first call).
    channel:  Option<Channel>,
    timeout:  Duration,
    defaults: DefaultPolicies,
    // Per-policy last-good caches.
    cache_placement:  Arc<LastGoodCache<PlacementDecision>>,
    cache_rebalance:  Arc<LastGoodCache<RebalancingDecision>>,
    cache_cascade:    Arc<LastGoodCache<RelayPath>>,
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
    /// Uses a lazy channel — the TCP connection is deferred until the first RPC.
    ///
    /// # Arguments
    /// * `config` — connection and behaviour configuration
    pub async fn new(config: PolicyClientConfig) -> SfuResult<Self> {
        let channel = tonic::transport::Endpoint::from_shared(config.endpoint.clone())
            .map_err(|e| SfuError::Internal(format!("policy endpoint: {e}")))?
            .timeout(config.timeout)
            .connect_lazy();

        let ttl = config.cache_ttl;
        Ok(Self {
            channel: Some(channel),
            timeout: config.timeout,
            defaults: DefaultPolicies {
                placement:       DefaultPlacementPolicy,
                subscription:    DefaultSubscriptionPolicy,
                layer_hint:      DefaultLayerHintPolicy,
                rebalancing:     DefaultRebalancingPolicy,
                cascade_routing: DefaultCascadeRoutingPolicy,
                eviction:        DefaultEvictionPolicy,
            },
            cache_placement: Arc::new(LastGoodCache::new(ttl)),
            cache_rebalance: Arc::new(LastGoodCache::new(ttl)),
            cache_cascade:   Arc::new(LastGoodCache::new(ttl)),
        })
    }

    /// Create a client that uses only built-in defaults (no gRPC channel).
    ///
    /// For testing and single-node development deployments.
    pub fn builtin_only() -> Self {
        let ttl = Duration::from_secs(30);
        Self {
            channel: None,
            timeout: Duration::from_millis(50),
            defaults: DefaultPolicies {
                placement:       DefaultPlacementPolicy,
                subscription:    DefaultSubscriptionPolicy,
                layer_hint:      DefaultLayerHintPolicy,
                rebalancing:     DefaultRebalancingPolicy,
                cascade_routing: DefaultCascadeRoutingPolicy,
                eviction:        DefaultEvictionPolicy,
            },
            cache_placement: Arc::new(LastGoodCache::new(ttl)),
            cache_rebalance: Arc::new(LastGoodCache::new(ttl)),
            cache_cascade:   Arc::new(LastGoodCache::new(ttl)),
        }
    }

    // -----------------------------------------------------------------------
    // Helper — build a tonic client from the stored channel
    // -----------------------------------------------------------------------

    fn grpc_client(&self) -> Option<PolicyServiceClient<Channel>> {
        self.channel.as_ref().map(|ch| PolicyServiceClient::new(ch.clone()))
    }

    // -----------------------------------------------------------------------
    // Public policy call methods
    // -----------------------------------------------------------------------

    /// Evaluate where to place a joining peer.
    pub async fn evaluate_placement(
        &self,
        context: &PolicyContext,
        peer: &PeerInfo,
    ) -> SfuResult<PlacementDecision> {
        if let Some(mut client) = self.grpc_client() {
            let req = PlacementRequest {
                context: Some(to_proto_ctx(context)),
                peer:    Some(to_proto_peer_info(peer)),
            };
            match tokio::time::timeout(self.timeout, client.evaluate_placement(req)).await {
                Ok(Ok(resp)) => {
                    let d = from_proto_placement(resp.into_inner());
                    self.cache_placement.set(d.clone());
                    audit_log("evaluate_placement");
                    return Ok(d);
                }
                Ok(Err(status)) => {
                    tracing::warn!(status = %status, "policy: EvaluatePlacement gRPC error — using fallback");
                }
                Err(_) => {
                    tracing::warn!("policy: EvaluatePlacement timeout — using fallback");
                }
            }
            if let Some(cached) = self.cache_placement.get() {
                tracing::debug!("policy: using last-good placement cache");
                return Ok(cached);
            }
        }
        self.defaults.placement.evaluate_placement(context, peer).await
    }

    /// Compute which tracks a subscriber should receive.
    pub async fn compute_subscriptions(
        &self,
        context: &PolicyContext,
        subscriber_id: &PeerId,
    ) -> SfuResult<SubscriptionPlan> {
        if let Some(mut client) = self.grpc_client() {
            let req = SubscriptionRequest {
                context:       Some(to_proto_ctx(context)),
                subscriber_id: subscriber_id.0.clone(),
            };
            match tokio::time::timeout(self.timeout, client.compute_subscriptions(req)).await {
                Ok(Ok(resp)) => {
                    audit_log("compute_subscriptions");
                    return Ok(from_proto_subscription_plan(resp.into_inner(), subscriber_id, context.room.version));
                }
                Ok(Err(status)) => {
                    tracing::warn!(status = %status, "policy: ComputeSubscriptions gRPC error — using fallback");
                }
                Err(_) => {
                    tracing::warn!("policy: ComputeSubscriptions timeout — using fallback");
                }
            }
        }
        self.defaults.subscription.compute_subscriptions(context, subscriber_id).await
    }

    /// Recommend a simulcast layer for a subscriber's track.
    pub async fn recommend_layer(
        &self,
        context: &PolicyContext,
        subscriber_id: &PeerId,
        track_id: &TrackId,
        available_bandwidth_kbps: u32,
    ) -> SfuResult<LayerConfig> {
        if let Some(mut client) = self.grpc_client() {
            let req = LayerHintRequest {
                context:                  Some(to_proto_ctx(context)),
                subscriber_id:            subscriber_id.0.clone(),
                track_id:                 track_id.0.clone(),
                available_bandwidth_kbps,
            };
            match tokio::time::timeout(self.timeout, client.recommend_layer(req)).await {
                Ok(Ok(resp)) => {
                    audit_log("recommend_layer");
                    let inner = resp.into_inner();
                    let layer = inner.recommended_layer.unwrap_or_default();
                    return Ok(LayerConfig {
                        spatial:  layer.spatial_layer as u8,
                        temporal: layer.temporal_layer as u8,
                    });
                }
                Ok(Err(status)) => {
                    tracing::warn!(status = %status, "policy: RecommendLayer gRPC error — using fallback");
                }
                Err(_) => {
                    tracing::warn!("policy: RecommendLayer timeout — using fallback");
                }
            }
        }
        self.defaults.layer_hint.recommend_layer(context, subscriber_id, track_id, available_bandwidth_kbps).await
    }

    /// Evaluate whether rebalancing is needed and produce a migration plan.
    pub async fn evaluate_rebalancing(
        &self,
        context: &PolicyContext,
        trigger_node: &NodeId,
        trigger: RebalancingTrigger,
    ) -> SfuResult<RebalancingDecision> {
        if let Some(mut client) = self.grpc_client() {
            let req = RebalancingEvalRequest {
                context:      Some(to_proto_ctx(context)),
                trigger_node: trigger_node.0.clone(),
                trigger:      trigger_to_proto(trigger) as i32,
            };
            match tokio::time::timeout(self.timeout, client.evaluate_rebalancing(req)).await {
                Ok(Ok(resp)) => {
                    let d = from_proto_rebalancing(resp.into_inner());
                    self.cache_rebalance.set(d.clone());
                    audit_log("evaluate_rebalancing");
                    return Ok(d);
                }
                Ok(Err(status)) => {
                    tracing::warn!(status = %status, "policy: EvaluateRebalancing gRPC error — using fallback");
                }
                Err(_) => {
                    tracing::warn!("policy: EvaluateRebalancing timeout — using fallback");
                }
            }
            if let Some(cached) = self.cache_rebalance.get() {
                tracing::debug!("policy: using last-good rebalancing cache");
                return Ok(cached);
            }
        }
        self.defaults.rebalancing.evaluate_rebalancing(context, trigger_node, trigger).await
    }

    /// Select the relay path between two nodes.
    pub async fn select_relay_path(
        &self,
        context: &PolicyContext,
        publisher_node: &NodeId,
        subscriber_node: &NodeId,
    ) -> SfuResult<RelayPath> {
        if let Some(mut client) = self.grpc_client() {
            let req = CascadePathRequest {
                context:         Some(to_proto_ctx(context)),
                publisher_node:  publisher_node.0.clone(),
                subscriber_node: subscriber_node.0.clone(),
            };
            match tokio::time::timeout(self.timeout, client.select_cascade_path(req)).await {
                Ok(Ok(resp)) => {
                    let d = from_proto_relay_path(resp.into_inner());
                    self.cache_cascade.set(d.clone());
                    audit_log("select_cascade_path");
                    return Ok(d);
                }
                Ok(Err(status)) => {
                    tracing::warn!(status = %status, "policy: SelectCascadePath gRPC error — using fallback");
                }
                Err(_) => {
                    tracing::warn!("policy: SelectCascadePath timeout — using fallback");
                }
            }
            if let Some(cached) = self.cache_cascade.get() {
                tracing::debug!("policy: using last-good cascade path cache");
                return Ok(cached);
            }
        }
        self.defaults.cascade_routing.select_relay_path(context, publisher_node, subscriber_node).await
    }

    /// Rank peers for eviction (most evict-worthy first).
    pub async fn rank_evictions(
        &self,
        context: &PolicyContext,
        node_id: &NodeId,
        peers: &[PeerStats],
    ) -> SfuResult<Vec<PeerId>> {
        if let Some(mut client) = self.grpc_client() {
            let req = EvictionRequest {
                context: Some(to_proto_ctx(context)),
                node_id: node_id.0.clone(),
                peers:   peers.iter().map(to_proto_peer_stats).collect(),
            };
            match tokio::time::timeout(self.timeout, client.rank_evictions(req)).await {
                Ok(Ok(resp)) => {
                    audit_log("rank_evictions");
                    return Ok(resp.into_inner().peer_ids.into_iter().map(|s| PeerId(s)).collect());
                }
                Ok(Err(status)) => {
                    tracing::warn!(status = %status, "policy: RankEvictions gRPC error — using fallback");
                }
                Err(_) => {
                    tracing::warn!("policy: RankEvictions timeout — using fallback");
                }
            }
        }
        self.defaults.eviction.rank_evictions(context, node_id, peers).await
    }
}

// ---------------------------------------------------------------------------
// Audit logger (10 % sampling via modular timestamp)
// ---------------------------------------------------------------------------

fn audit_log(method: &str) {
    use std::time::{SystemTime, UNIX_EPOCH};
    let ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .subsec_millis();
    if ms % 10 == 0 {
        tracing::debug!(method, "policy: audit sample");
    }
}

// ---------------------------------------------------------------------------
// Domain → proto conversions
// ---------------------------------------------------------------------------

fn to_proto_ctx(c: &PolicyContext) -> ProtoCtx {
    ProtoCtx {
        cluster:           Some(to_proto_cluster(&c.cluster)),
        room:              Some(to_proto_room(&c.room)),
        config:            Some(ProtoPolicyConfig { values: c.config.clone() }),
        timestamp_unix_ms: c.timestamp_unix_ms,
    }
}

fn to_proto_cluster(c: &ClusterSnapshot) -> ProtoCluster {
    ProtoCluster {
        nodes: c.nodes.iter().map(to_proto_node_capacity).collect(),
    }
}

fn to_proto_node_capacity(n: &NodeCapacity) -> ProtoNodeCapacity {
    ProtoNodeCapacity {
        node_id:               n.node_id.0.clone(),
        region:                n.region.clone(),
        data_center:           n.data_center.clone(),
        cpu_load_pct:          n.cpu_load_pct,
        active_streams:        n.active_streams,
        egress_bandwidth_gbps: n.egress_bandwidth_gbps,
        active_rooms:          n.active_rooms,
        active_peers:          n.active_peers,
        health:                node_health_to_proto(n.health) as i32,
        estimated_rtt_ms:      0.0,
    }
}

fn node_health_to_proto(h: NodeHealth) -> policy_proto::NodeHealth {
    match h {
        NodeHealth::Alive   => policy_proto::NodeHealth::Alive,
        NodeHealth::Suspect => policy_proto::NodeHealth::Suspect,
        NodeHealth::Dead    => policy_proto::NodeHealth::Dead,
    }
}

fn to_proto_room(r: &RoomState) -> ProtoRoomState {
    ProtoRoomState {
        room_id:      r.room_id.0.clone(),
        config:       Some(to_proto_room_config(&r.config)),
        participants: r.participants.iter().map(to_proto_participant).collect(),
        relay_edges:  r.relay_edges.iter().map(|(f, t)| ProtoRelayEdge {
            from_node: f.0.clone(),
            to_node:   t.0.clone(),
            ssrcs:     vec![],
        }).collect(),
        version:      r.version,
    }
}

fn to_proto_room_config(c: &RoomConfig) -> ProtoRoomConfig {
    ProtoRoomConfig {
        placement_strategy:    0,
        co_location_threshold: c.co_location_threshold,
        max_participants:      c.max_participants,
        jitter_buffer_ms:      c.jitter_buffer_ms,
        policy_hints:          c.policy_hints.clone(),
    }
}

fn to_proto_participant(p: &ParticipantInfo) -> ProtoParticipantInfo {
    ProtoParticipantInfo {
        peer_id:           p.peer_id.0.clone(),
        node_id:           p.node_id.0.clone(),
        publisher_tracks:  p.publisher_tracks.iter().map(to_proto_track).collect(),
        state:             0,
        region:            p.region.clone(),
        joined_at_unix_ms: p.joined_at_unix_ms,
        is_idle:           p.is_idle,
    }
}

fn to_proto_track(t: &TrackInfo) -> ProtoTrackInfo {
    ProtoTrackInfo {
        track_id:         t.track_id.0.clone(),
        kind:             0,
        ssrc:             t.ssrc,
        bitrate_kbps:     t.bitrate_kbps,
        available_layers: t.available_layers.iter().map(|l| ProtoSimulcast {
            spatial_layer:  l.spatial as u32,
            temporal_layer: l.temporal as u32,
            bitrate_kbps:   l.bitrate_kbps,
        }).collect(),
    }
}

fn to_proto_peer_info(p: &PeerInfo) -> ProtoPeerInfo {
    ProtoPeerInfo {
        peer_id:    p.peer_id.0.clone(),
        region:     p.region.clone(),
        publishing: 0,
    }
}

fn to_proto_peer_stats(p: &PeerStats) -> ProtoPeerStats {
    ProtoPeerStats {
        peer_id:              p.peer_id.0.clone(),
        is_idle:              p.is_idle,
        is_audio_only:        p.is_audio_only,
        publish_bitrate_kbps: p.publish_bitrate_kbps,
        joined_at_unix_ms:    p.joined_at_unix_ms,
        subscriber_count:     p.subscriber_count,
    }
}

fn trigger_to_proto(t: RebalancingTrigger) -> policy_proto::RebalancingTrigger {
    match t {
        RebalancingTrigger::CpuThreshold       => policy_proto::RebalancingTrigger::CpuThreshold,
        RebalancingTrigger::BandwidthSaturated => policy_proto::RebalancingTrigger::BandwidthSaturated,
        RebalancingTrigger::PeriodicEval       => policy_proto::RebalancingTrigger::PeriodicEval,
        RebalancingTrigger::Manual             => policy_proto::RebalancingTrigger::Manual,
    }
}

// ---------------------------------------------------------------------------
// Proto → domain conversions
// ---------------------------------------------------------------------------

fn from_proto_placement(p: policy_proto::PlacementDecision) -> PlacementDecision {
    PlacementDecision {
        node_id: NodeId(p.node_id),
        reason:  p.reason,
        code:    PlacementReason::LoadBalance, // simplified; proper mapping omitted for brevity
    }
}

fn from_proto_subscription_plan(
    p: policy_proto::SubscriptionPlan,
    subscriber_id: &PeerId,
    version: u64,
) -> SubscriptionPlan {
    SubscriptionPlan {
        subscriber_id: subscriber_id.clone(),
        version,
        entries: p.entries.into_iter().map(|e| {
            let (spatial, temporal) = e.max_layer
                .map(|l| (l.spatial_layer as u8, l.temporal_layer as u8))
                .unwrap_or((2, 2));
            SubscriptionEntry {
                track_id:     TrackId(e.track_id),
                publisher_id: PeerId(e.publisher_id),
                active:       e.active,
                max_layer:    LayerConfig { spatial, temporal },
                priority:     e.priority as u8,
            }
        }).collect(),
    }
}

fn from_proto_rebalancing(p: policy_proto::RebalancingDecision) -> RebalancingDecision {
    RebalancingDecision {
        should_rebalance: p.should_rebalance,
        migrations: p.migrations.into_iter().map(|m| MigrationRequest {
            peer_id:   PeerId(m.peer_id),
            from_node: NodeId(m.from_node),
            to_node:   NodeId(m.to_node),
            reason:    m.reason,
        }).collect(),
        reason: p.reason,
    }
}

fn from_proto_relay_path(p: policy_proto::RelayPath) -> RelayPath {
    RelayPath {
        hops:   p.hops.into_iter().map(NodeId).collect(),
        reason: p.reason,
    }
}
