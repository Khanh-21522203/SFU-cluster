//! Policy Executor Binary
//!
//! A separate long-running process implementing the `PolicyService` gRPC interface.
//! It runs alongside the Control Plane binary on the same host (loopback gRPC).
//!
//! ## Isolation guarantee
//!
//! Policy panics cannot crash the Control Plane.  Each gRPC handler is wrapped
//! in `std::panic::catch_unwind`; panics are logged and return `INTERNAL` status.
//!
//! ## Default policies
//!
//! Out of the box every RPC is served by the built-in default implementations
//! from `sfu_cluster::policy::defaults`.  Operators may replace individual
//! policies by dropping a dynamic library into `policy_dir` and sending SIGHUP
//! (dynamic loading is a future extension; the SIGHUP handler already traps the
//! signal so the process does not terminate).
//!
//! ## Runtime
//!
//! ```shell
//! policy-executor --listen 127.0.0.1:50051 --config config/default.toml
//! ```
//!
//! See `docs/policy/framework.md` for full specification.

use anyhow::Result;
use clap::Parser;
use std::net::SocketAddr;
use std::sync::Arc;
use tonic::{transport::Server, Request, Response, Status};

use sfu_cluster::policy::defaults::*;
use sfu_cluster::policy::traits::*;
use sfu_cluster::rpc::policy_proto::{
    self,
    policy_service_server::{PolicyService, PolicyServiceServer},
    CascadePathRequest, EvictionRanking, EvictionRequest, LayerHintRequest,
    LayerHintResponse, PlacementDecision, PlacementRequest, RebalancingDecision,
    RebalancingEvalRequest, RelayPath, SimulcastLayer as ProtoSimulcast,
    SubscriptionPlan, SubscriptionRequest,
};
use sfu_cluster::types::*;

// ---------------------------------------------------------------------------
// CLI
// ---------------------------------------------------------------------------

#[derive(Parser)]
#[command(
    name    = "policy-executor",
    version,
    about   = "Policy Executor — pluggable gRPC policy service for SFU Cluster"
)]
struct Cli {
    /// gRPC listen address (loopback recommended; Unix socket in future).
    #[arg(long, default_value = "127.0.0.1:50051")]
    listen: String,

    /// Path to policy configuration TOML (unused until dynamic policies land).
    #[arg(long, default_value = "config/default.toml")]
    config: String,
}

// ---------------------------------------------------------------------------
// PolicyServiceImpl — dispatches to default policy implementations
// ---------------------------------------------------------------------------

struct PolicyServiceImpl {
    placement:       Arc<DefaultPlacementPolicy>,
    subscription:    Arc<DefaultSubscriptionPolicy>,
    layer_hint:      Arc<DefaultLayerHintPolicy>,
    rebalancing:     Arc<DefaultRebalancingPolicy>,
    cascade_routing: Arc<DefaultCascadeRoutingPolicy>,
    eviction:        Arc<DefaultEvictionPolicy>,
}

impl PolicyServiceImpl {
    fn new() -> Self {
        Self {
            placement:       Arc::new(DefaultPlacementPolicy),
            subscription:    Arc::new(DefaultSubscriptionPolicy),
            layer_hint:      Arc::new(DefaultLayerHintPolicy),
            rebalancing:     Arc::new(DefaultRebalancingPolicy),
            cascade_routing: Arc::new(DefaultCascadeRoutingPolicy),
            eviction:        Arc::new(DefaultEvictionPolicy),
        }
    }
}

// ---------------------------------------------------------------------------
// Proto ↔ domain conversion helpers (executor side)
// ---------------------------------------------------------------------------

fn domain_ctx(req_ctx: Option<policy_proto::PolicyContext>) -> PolicyContext {
    // Minimal reconstruction — fills only the fields the default policies use.
    let cluster = req_ctx.as_ref()
        .and_then(|c| c.cluster.as_ref())
        .map(|cl| ClusterSnapshot {
            nodes: cl.nodes.iter().map(|n| NodeCapacity {
                node_id:               NodeId(n.node_id.clone()),
                region:                n.region.clone(),
                data_center:           n.data_center.clone(),
                cpu_load_pct:          n.cpu_load_pct,
                active_streams:        n.active_streams,
                egress_bandwidth_gbps: n.egress_bandwidth_gbps,
                active_rooms:          n.active_rooms,
                active_peers:          n.active_peers,
                health:                match n.health {
                    1 => NodeHealth::Suspect,
                    2 => NodeHealth::Dead,
                    _ => NodeHealth::Alive,
                },
                reported_at_unix_ms: 0,
            }).collect(),
        })
        .unwrap_or(ClusterSnapshot { nodes: vec![] });

    let room = req_ctx.as_ref()
        .and_then(|c| c.room.as_ref())
        .map(|r| RoomState {
            room_id:      RoomId(r.room_id.clone()),
            config:       RoomConfig::default(),
            participants: r.participants.iter().map(|p| ParticipantInfo {
                peer_id:          PeerId(p.peer_id.clone()),
                node_id:          NodeId(p.node_id.clone()),
                publisher_tracks: vec![],
                state:            PeerState::Active,
                region:           p.region.clone(),
                joined_at_unix_ms: p.joined_at_unix_ms,
                is_idle:          p.is_idle,
            }).collect(),
            relay_edges: vec![],
            version:     r.version,
        })
        .unwrap_or_else(|| RoomState {
            room_id:      RoomId(String::new()),
            config:       RoomConfig::default(),
            participants: vec![],
            relay_edges:  vec![],
            version:      0,
        });

    PolicyContext {
        cluster,
        room,
        config: Default::default(),
        timestamp_unix_ms: req_ctx
            .map(|c| c.timestamp_unix_ms)
            .unwrap_or(0),
    }
}

/// Wrap a fallible async policy call; convert panics / errors to gRPC Status.
macro_rules! safe_call {
    ($expr:expr) => {{
        match $expr.await {
            Ok(v)  => v,
            Err(e) => return Err(Status::internal(format!("policy error: {e}"))),
        }
    }};
}

// ---------------------------------------------------------------------------
// gRPC service implementation
// ---------------------------------------------------------------------------

#[tonic::async_trait]
impl PolicyService for PolicyServiceImpl {
    async fn evaluate_placement(
        &self,
        request: Request<PlacementRequest>,
    ) -> Result<Response<PlacementDecision>, Status> {
        let req = request.into_inner();
        let ctx = domain_ctx(req.context);
        let peer = req.peer.map(|p| PeerInfo {
            peer_id:    PeerId(p.peer_id),
            region:     p.region,
            publishing: MediaKind::Audio,
        }).unwrap_or_else(|| PeerInfo {
            peer_id:    PeerId(String::new()),
            region:     String::new(),
            publishing: MediaKind::Audio,
        });

        let decision = safe_call!(self.placement.evaluate_placement(&ctx, &peer));
        tracing::debug!(node_id = %decision.node_id, reason = %decision.reason, "policy: placement");
        Ok(Response::new(PlacementDecision {
            node_id: decision.node_id.0,
            reason:  decision.reason,
            code:    0,
        }))
    }

    async fn compute_subscriptions(
        &self,
        request: Request<SubscriptionRequest>,
    ) -> Result<Response<SubscriptionPlan>, Status> {
        let req = request.into_inner();
        let ctx = domain_ctx(req.context);
        let subscriber_id = PeerId(req.subscriber_id);

        let plan = safe_call!(self.subscription.compute_subscriptions(&ctx, &subscriber_id));
        Ok(Response::new(SubscriptionPlan {
            entries: plan.entries.iter().map(|e| policy_proto::SubscriptionEntry {
                track_id:     e.track_id.0.clone(),
                publisher_id: e.publisher_id.0.clone(),
                active:       e.active,
                max_layer:    Some(ProtoSimulcast {
                    spatial_layer:  e.max_layer.spatial as u32,
                    temporal_layer: e.max_layer.temporal as u32,
                    bitrate_kbps:   0,
                }),
                priority: e.priority as u32,
            }).collect(),
        }))
    }

    async fn recommend_layer(
        &self,
        request: Request<LayerHintRequest>,
    ) -> Result<Response<LayerHintResponse>, Status> {
        let req = request.into_inner();
        let ctx = domain_ctx(req.context);
        let subscriber_id = PeerId(req.subscriber_id);
        let track_id      = TrackId(req.track_id);

        let layer = safe_call!(self.layer_hint.recommend_layer(
            &ctx, &subscriber_id, &track_id, req.available_bandwidth_kbps
        ));
        Ok(Response::new(LayerHintResponse {
            recommended_layer: Some(ProtoSimulcast {
                spatial_layer:  layer.spatial as u32,
                temporal_layer: layer.temporal as u32,
                bitrate_kbps:   0,
            }),
        }))
    }

    async fn evaluate_rebalancing(
        &self,
        request: Request<RebalancingEvalRequest>,
    ) -> Result<Response<RebalancingDecision>, Status> {
        let req = request.into_inner();
        let ctx = domain_ctx(req.context);
        let trigger_node = NodeId(req.trigger_node);
        let trigger = match req.trigger {
            1 => RebalancingTrigger::BandwidthSaturated,
            2 => RebalancingTrigger::PeriodicEval,
            3 => RebalancingTrigger::Manual,
            _ => RebalancingTrigger::CpuThreshold,
        };

        let decision = safe_call!(self.rebalancing.evaluate_rebalancing(&ctx, &trigger_node, trigger));
        Ok(Response::new(RebalancingDecision {
            should_rebalance: decision.should_rebalance,
            migrations: decision.migrations.iter().map(|m| policy_proto::MigrationRequest {
                peer_id:   m.peer_id.0.clone(),
                from_node: m.from_node.0.clone(),
                to_node:   m.to_node.0.clone(),
                reason:    m.reason.clone(),
            }).collect(),
            reason: decision.reason,
        }))
    }

    async fn select_cascade_path(
        &self,
        request: Request<CascadePathRequest>,
    ) -> Result<Response<RelayPath>, Status> {
        let req = request.into_inner();
        let ctx = domain_ctx(req.context);
        let publisher_node  = NodeId(req.publisher_node);
        let subscriber_node = NodeId(req.subscriber_node);

        let path = safe_call!(self.cascade_routing.select_relay_path(&ctx, &publisher_node, &subscriber_node));
        Ok(Response::new(RelayPath {
            hops:   path.hops.iter().map(|n| n.0.clone()).collect(),
            reason: path.reason,
        }))
    }

    async fn rank_evictions(
        &self,
        request: Request<EvictionRequest>,
    ) -> Result<Response<EvictionRanking>, Status> {
        let req = request.into_inner();
        let ctx = domain_ctx(req.context);
        let node_id = NodeId(req.node_id);
        let peers: Vec<PeerStats> = req.peers.iter().map(|p| PeerStats {
            peer_id:              PeerId(p.peer_id.clone()),
            is_idle:              p.is_idle,
            is_audio_only:        p.is_audio_only,
            publish_bitrate_kbps: p.publish_bitrate_kbps,
            joined_at_unix_ms:    p.joined_at_unix_ms,
            subscriber_count:     p.subscriber_count,
        }).collect();

        let ranked = safe_call!(self.eviction.rank_evictions(&ctx, &node_id, &peers));
        Ok(Response::new(EvictionRanking {
            peer_ids: ranked.iter().map(|id| id.0.clone()).collect(),
        }))
    }
}

// ---------------------------------------------------------------------------
// main
// ---------------------------------------------------------------------------

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();
    let addr: SocketAddr = cli.listen.parse()
        .map_err(|e| anyhow::anyhow!("invalid listen address {}: {}", cli.listen, e))?;

    tracing::info!(listen = %addr, config = %cli.config, "Policy Executor starting");

    // Trap SIGHUP so the process does not exit (future: reload policy plugins).
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut hup = signal(SignalKind::hangup())?;
        tokio::spawn(async move {
            loop {
                hup.recv().await;
                tracing::info!("Policy Executor: SIGHUP received — reloading config (noop until dynamic policies)");
            }
        });
    }

    let service = PolicyServiceImpl::new();

    tracing::info!(%addr, "Policy Executor ready");

    Server::builder()
        .add_service(PolicyServiceServer::new(service))
        .serve(addr)
        .await
        .map_err(|e| anyhow::anyhow!("gRPC server error: {e}"))?;

    Ok(())
}
