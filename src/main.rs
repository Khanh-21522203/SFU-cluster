//! SFU Cluster Platform -- Main Binary
//!
//! Single binary that supports multiple roles via `--role`:
//! - `gateway`  -- Signal Gateway only
//! - `node`     -- SFU Node (forwarding engine + relay + heartbeat)
//! - `control`  -- Control Plane (Room Manager + SE + NHM + Admin)
//! - `full`     -- All roles in one process (development mode)

use std::net::SocketAddr;
use std::sync::Arc;

use clap::Parser;
use sfu_cluster::admin::grpc::AdminServiceImpl;
use sfu_cluster::admin::routes::{AdminAppState, serve as admin_http_serve};
use sfu_cluster::config::GatewayConfig;
use sfu_cluster::control::health::monitor::{NodeHealthMonitor, NhmConfig};
use sfu_cluster::control::room_manager::RoomManager;
use sfu_cluster::control::subscription_engine::{SubscriptionEngine, spawn_relay_renewal};
use sfu_cluster::gateway::GatewayRuntimeConfig;
use sfu_cluster::policy::client::PolicyClient;
use sfu_cluster::relay::{RelayManagerApi, RelayStreamEvent, RelayStreamId};
use sfu_cluster::rpc::sfu_node_pool::SfuNodeClientPool;
use sfu_cluster::state::{StateStoreConfig, init as state_init};
use sfu_cluster::types::{NodeId, PeerId, SfuError, SfuResult};

use tokio::sync::broadcast;

// ── Admin gRPC proto imports ──────────────────────────────────────────────────
use sfu_cluster::rpc::admin_proto::admin_service_server::AdminServiceServer;

#[derive(Parser)]
#[command(
    name = "sfu-cluster",
    version,
    about = "Distributed SFU Cluster Platform for real-time audio/video"
)]
struct Cli {
    /// Role to run: gateway, node, control, full
    #[arg(long, default_value = "full")]
    role: String,

    /// Path to configuration file
    #[arg(long, default_value = "config/default.toml")]
    config: String,

    /// Admin API bearer token (also read from ADMIN_API_TOKEN env var)
    #[arg(long, env = "ADMIN_API_TOKEN", default_value = "dev-token")]
    admin_token: String,

    /// Admin HTTP server bind address
    #[arg(long, default_value = "0.0.0.0:8080")]
    admin_http_addr: String,

    /// Admin gRPC server bind address
    #[arg(long, default_value = "0.0.0.0:8081")]
    admin_grpc_addr: String,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Initialize tracing subscriber for structured logging.
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();
    tracing::info!(role = %cli.role, config = %cli.config, "Starting SFU Cluster");

    // Load state store config (dev defaults for now).
    let state_cfg = StateStoreConfig::default();

    match cli.role.as_str() {
        // ── Gateway role ─────────────────────────────────────────────────────
        "gateway" => {
            tracing::info!("Starting Signal Gateway");

            let (state_store, death_rx) = state_init(&state_cfg)
                .await
                .map_err(|e| anyhow::anyhow!("State store init failed: {}", e))?;

            let gw_cfg      = default_gateway_config();
            let runtime_cfg = GatewayRuntimeConfig::from_config(&gw_cfg);

            let (room_mgr, sub_engine, relay_mgr, sfu_pool) =
                build_full_control_plane(Arc::clone(&state_store));

            // Wire NHM (gateway mode: death events logged, no admin API).
            let nhm = NodeHealthMonitor::new(
                NhmConfig::default(),
                Arc::clone(&state_store),
                Arc::clone(&room_mgr),
                state_cfg.local_node_id.clone(),
            );
            nhm.wire_swim_deaths(death_rx);
            tokio::spawn(nhm.run());

            Arc::clone(&sub_engine).spawn_commit_listener();
            spawn_relay_renewal(Arc::clone(&sub_engine), Arc::clone(&relay_mgr));

            let event_rx    = room_mgr.subscribe_events();
            let sub_engine2: Arc<dyn sfu_cluster::control::subscription_engine::SubscriptionEngineApi>
                = sub_engine;

            tracing::info!(ws_port = gw_cfg.websocket_port, "gateway: WebSocket server starting");

            sfu_cluster::gateway::spawn(runtime_cfg, room_mgr, sfu_pool, event_rx, sub_engine2)
                .await
                .map_err(|e| anyhow::anyhow!("Gateway error: {}", e))?;
        }

        // ── Node role ────────────────────────────────────────────────────────
        "node" => {
            tracing::info!("Starting SFU Node");
            // TODO(node-role): Initialize forwarding engine + relay + heartbeat + gRPC.
            // The node role is implemented via the SfuNodeControl gRPC service
            // (src/rpc/sfu_node_server.rs) and the forwarding pipeline
            // (src/forwarding/pipeline.rs). Full node bootstrap is the next phase.
            tokio::signal::ctrl_c().await?;
        }

        // ── Control role ─────────────────────────────────────────────────────
        "control" => {
            tracing::info!("Starting Control Plane");

            let (state_store, death_rx) = state_init(&state_cfg)
                .await
                .map_err(|e| anyhow::anyhow!("State store init failed: {}", e))?;

            tracing::info!("State store ready");

            let (room_mgr, sub_engine, relay_mgr, _sfu_pool) =
                build_full_control_plane(Arc::clone(&state_store));

            // ── Node Health Monitor ───────────────────────────────────────────
            let nhm = NodeHealthMonitor::new(
                NhmConfig::default(),
                Arc::clone(&state_store),
                Arc::clone(&room_mgr),
                state_cfg.local_node_id.clone(),
            );
            nhm.wire_swim_deaths(death_rx);
            tokio::spawn(Arc::clone(&nhm).run());
            tracing::info!("NHM started");

            // ── Subscription Engine commit listener ───────────────────────────
            Arc::clone(&sub_engine).spawn_commit_listener();
            spawn_relay_renewal(Arc::clone(&sub_engine), Arc::clone(&relay_mgr));
            tracing::info!("SubscriptionEngine commit listener started");

            // ── Admin HTTP server ─────────────────────────────────────────────
            let admin_state = AdminAppState {
                state_store:  Arc::clone(&state_store),
                room_manager: Arc::clone(&room_mgr),
                admin_token:  cli.admin_token.clone(),
            };
            let http_addr: SocketAddr = cli.admin_http_addr.parse()
                .map_err(|e| anyhow::anyhow!("Invalid admin HTTP addr: {}", e))?;
            tokio::spawn(async move {
                if let Err(e) = admin_http_serve(admin_state, http_addr).await {
                    tracing::error!(error = %e, "Admin HTTP server exited");
                }
            });
            tracing::info!(%http_addr, "Admin HTTP server starting");

            // ── Admin gRPC server ─────────────────────────────────────────────
            let grpc_addr: SocketAddr = cli.admin_grpc_addr.parse()
                .map_err(|e| anyhow::anyhow!("Invalid admin gRPC addr: {}", e))?;
            let admin_svc = AdminServiceImpl::new(
                Arc::clone(&state_store),
                Arc::clone(&room_mgr),
            );
            tokio::spawn(async move {
                if let Err(e) = tonic::transport::Server::builder()
                    .add_service(AdminServiceServer::new(admin_svc))
                    .serve(grpc_addr)
                    .await
                {
                    tracing::error!(error = %e, "Admin gRPC server exited");
                }
            });
            tracing::info!(%grpc_addr, "Admin gRPC server starting");

            tokio::signal::ctrl_c().await?;
        }

        // ── Full mode (dev) ───────────────────────────────────────────────────
        "full" => {
            tracing::info!("Starting Full mode (all roles)");

            let (state_store, death_rx) = state_init(&state_cfg)
                .await
                .map_err(|e| anyhow::anyhow!("State store init failed: {}", e))?;

            tracing::info!("State store ready (full mode)");

            let (room_mgr, sub_engine, relay_mgr, sfu_pool) =
                build_full_control_plane(Arc::clone(&state_store));

            // ── NHM + SE ──────────────────────────────────────────────────────
            let nhm = NodeHealthMonitor::new(
                NhmConfig::default(),
                Arc::clone(&state_store),
                Arc::clone(&room_mgr),
                state_cfg.local_node_id.clone(),
            );
            nhm.wire_swim_deaths(death_rx);
            tokio::spawn(Arc::clone(&nhm).run());

            Arc::clone(&sub_engine).spawn_commit_listener();
            spawn_relay_renewal(Arc::clone(&sub_engine), Arc::clone(&relay_mgr));

            tracing::info!("Control plane services started");

            // ── Admin HTTP (non-blocking) ─────────────────────────────────────
            let admin_state = AdminAppState {
                state_store:  Arc::clone(&state_store),
                room_manager: Arc::clone(&room_mgr),
                admin_token:  cli.admin_token.clone(),
            };
            let http_addr: SocketAddr = cli.admin_http_addr.parse()
                .map_err(|e| anyhow::anyhow!("Invalid admin HTTP addr: {}", e))?;
            tokio::spawn(async move {
                if let Err(e) = admin_http_serve(admin_state, http_addr).await {
                    tracing::error!(error = %e, "Admin HTTP server exited");
                }
            });

            // ── Admin gRPC (non-blocking) ─────────────────────────────────────
            let grpc_addr: SocketAddr = cli.admin_grpc_addr.parse()
                .map_err(|e| anyhow::anyhow!("Invalid admin gRPC addr: {}", e))?;
            let admin_svc = AdminServiceImpl::new(
                Arc::clone(&state_store),
                Arc::clone(&room_mgr),
            );
            tokio::spawn(async move {
                if let Err(e) = tonic::transport::Server::builder()
                    .add_service(AdminServiceServer::new(admin_svc))
                    .serve(grpc_addr)
                    .await
                {
                    tracing::error!(error = %e, "Admin gRPC server exited");
                }
            });

            tracing::info!(%http_addr, %grpc_addr, "Admin servers starting");

            // ── Gateway (blocks until shutdown) ───────────────────────────────
            let gw_cfg      = default_gateway_config();
            let runtime_cfg = GatewayRuntimeConfig::from_config(&gw_cfg);
            let event_rx    = room_mgr.subscribe_events();
            let se_gw: Arc<dyn sfu_cluster::control::subscription_engine::SubscriptionEngineApi>
                = sub_engine;

            tracing::info!(
                ws_port = gw_cfg.websocket_port,
                "full mode: WebSocket gateway starting"
            );

            sfu_cluster::gateway::spawn(runtime_cfg, room_mgr, sfu_pool, event_rx, se_gw)
                .await
                .map_err(|e| anyhow::anyhow!("Gateway error: {}", e))?;
        }

        _ => {
            anyhow::bail!("Unknown role: {}. Use: gateway, node, control, full", cli.role);
        }
    }

    tracing::info!("Shutting down gracefully");
    Ok(())
}

// ---------------------------------------------------------------------------
// Control plane wiring helpers
// ---------------------------------------------------------------------------

/// Minimal control plane for gateway mode: no SE commit listener, no NHM.
///
/// Returns `(room_manager, sfu_pool, event_receiver)`.
fn build_control_plane(
    state_store: Arc<dyn sfu_cluster::state::ClusterStateStore>,
) -> (
    Arc<RoomManager>,
    Arc<SfuNodeClientPool>,
    broadcast::Receiver<sfu_cluster::types::RoomEvent>,
) {
    let policy_client = Arc::new(PolicyClient::builtin_only());
    let sfu_pool      = Arc::new(SfuNodeClientPool::new());
    let relay_mgr     = Arc::new(StubRelayManager::new());

    let sub_engine = Arc::new(SubscriptionEngine::new(
        Arc::clone(&state_store),
        Arc::clone(&policy_client),
        Arc::clone(&relay_mgr) as Arc<dyn RelayManagerApi>,
        Arc::clone(&sfu_pool),
    ));

    let room_mgr = Arc::new(RoomManager::new(
        state_store,
        policy_client,
        sub_engine,
        Arc::clone(&sfu_pool),
    ));

    let event_rx = room_mgr.subscribe_events();
    (room_mgr, sfu_pool, event_rx)
}

/// Full control-plane wiring: Room Manager + Subscription Engine + relay manager + SFU pool.
///
/// Returns `(room_manager, sub_engine, relay_manager, sfu_pool)`.
fn build_full_control_plane(
    state_store: Arc<dyn sfu_cluster::state::ClusterStateStore>,
) -> (
    Arc<dyn sfu_cluster::control::room_manager::RoomManagerApi>,
    Arc<SubscriptionEngine>,
    Arc<dyn RelayManagerApi>,
    Arc<SfuNodeClientPool>,
) {
    let policy_client = Arc::new(PolicyClient::builtin_only());
    let sfu_pool      = Arc::new(SfuNodeClientPool::new());
    let relay_mgr: Arc<dyn RelayManagerApi> = Arc::new(StubRelayManager::new());

    let sub_engine = Arc::new(SubscriptionEngine::new(
        Arc::clone(&state_store),
        Arc::clone(&policy_client),
        Arc::clone(&relay_mgr),
        Arc::clone(&sfu_pool),
    ));

    // Coerce to trait object for RoomManager (which expects dyn SubscriptionEngineApi).
    let se_for_rm: Arc<dyn sfu_cluster::control::subscription_engine::SubscriptionEngineApi> = {
        let x: Arc<SubscriptionEngine> = Arc::clone(&sub_engine);
        x
    };

    let room_mgr: Arc<dyn sfu_cluster::control::room_manager::RoomManagerApi> =
        Arc::new(RoomManager::new(
            state_store,
            policy_client,
            se_for_rm,
            Arc::clone(&sfu_pool),
        ));

    (room_mgr, sub_engine, relay_mgr, sfu_pool)
}

/// Build a `GatewayConfig` with dev-mode defaults.
///
/// - `websocket_port = 7100`
/// - `grpc_port = 7101`
/// - `jwt_secret_hex = ""` → auth bypass (WARN logged at first auth attempt)
/// - Rate limits: 10 joins/room/s, 20 ICE cands/peer/s, 100 conns/IP
fn default_gateway_config() -> GatewayConfig {
    use sfu_cluster::config::RateLimitConfig;
    GatewayConfig {
        websocket_port: 7100,
        grpc_port:      7101,
        jwt_secret_hex: String::new(),
        rate_limit: RateLimitConfig {
            join_per_room_per_sec:  10,
            ice_candidates_per_sec: 20,
            max_connections_per_ip: 100,
        },
    }
}

// ---------------------------------------------------------------------------
// StubRelayManager — dev-mode no-op implementation of RelayManagerApi
// ---------------------------------------------------------------------------

/// No-op relay manager used in dev / gateway-only mode.
///
/// All relay calls are silently ignored. Not suitable for production.
struct StubRelayManager {
    event_tx: broadcast::Sender<RelayStreamEvent>,
}

impl StubRelayManager {
    fn new() -> Self {
        let (event_tx, _) = broadcast::channel(16);
        Self { event_tx }
    }
}

#[async_trait::async_trait]
impl RelayManagerApi for StubRelayManager {
    async fn open_relay_stream(
        &self,
        _target_node:      &NodeId,
        ssrc:              u32,
        _publisher_peer_id: &PeerId,
    ) -> SfuResult<RelayStreamId> {
        Ok(RelayStreamId { target_node: NodeId("stub".into()), ssrc })
    }

    async fn close_relay_stream(&self, _target_node: &NodeId, _ssrc: u32) -> SfuResult<()> {
        Ok(())
    }

    async fn renew_relay_streams(
        &self,
        _target_node:  &NodeId,
        _active_ssrcs: &[u32],
    ) -> SfuResult<()> {
        Ok(())
    }

    fn subscribe_stream_events(&self) -> broadcast::Receiver<RelayStreamEvent> {
        self.event_tx.subscribe()
    }
}
