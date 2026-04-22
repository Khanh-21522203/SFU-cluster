//! SFU Cluster Platform -- Main Binary
//!
//! Single binary that supports multiple roles via `--role`:
//! - `gateway`  -- Signal Gateway only
//! - `node`     -- SFU Node (forwarding engine + relay + heartbeat)
//! - `control`  -- Control Plane (Room Manager + SE + NHM + Admin)
//! - `full`     -- All roles in one process (development mode)

use std::sync::Arc;

use clap::Parser;
use sfu_cluster::config::GatewayConfig;
use sfu_cluster::control::room_manager::RoomManager;
use sfu_cluster::control::subscription_engine::SubscriptionEngine;
use sfu_cluster::gateway::GatewayRuntimeConfig;
use sfu_cluster::policy::client::PolicyClient;
use sfu_cluster::relay::{RelayManagerApi, RelayStreamEvent, RelayStreamId};
use sfu_cluster::rpc::sfu_node_pool::SfuNodeClientPool;
use sfu_cluster::state::{StateStoreConfig, init as state_init};
use sfu_cluster::types::{NodeId, PeerId, SfuError, SfuResult};

use tokio::sync::broadcast;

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

    // TODO: Load and validate configuration from TOML.
    // For now we use defaults, which boot a single-node dev cluster.
    // let config = sfu_cluster::config::load(&cli.config)?;
    let state_cfg = StateStoreConfig::default();

    match cli.role.as_str() {
        // ── Gateway role ─────────────────────────────────────────────────────
        "gateway" => {
            tracing::info!("Starting Signal Gateway");

            let state_store = state_init(&state_cfg)
                .await
                .map_err(|e| anyhow::anyhow!("State store init failed: {}", e))?;

            let gw_cfg      = default_gateway_config();
            let runtime_cfg = GatewayRuntimeConfig::from_config(&gw_cfg);

            let (room_mgr, sfu_pool, event_rx) =
                build_control_plane(state_store);

            tracing::info!(ws_port = gw_cfg.websocket_port, "gateway: WebSocket server starting");

            sfu_cluster::gateway::spawn(runtime_cfg, room_mgr, sfu_pool, event_rx)
                .await
                .map_err(|e| anyhow::anyhow!("Gateway error: {}", e))?;
        }

        // ── Node role ────────────────────────────────────────────────────────
        "node" => {
            tracing::info!("Starting SFU Node");
            // TODO: Start SFU Node.
            //   - Initialize forwarding engine (SubscriptionTableHandle, SrtpSessionPool, RtpRouter)
            //   - Initialize relay connection manager (quinn endpoint)
            //   - Start heartbeat sender (1 s interval, publishes NodeCapacity to gossip)
            //   - Start gRPC server for SfuNodeControl service
            //   - Bind UDP socket for ICE/DTLS/SRTP
            tokio::signal::ctrl_c().await?;
        }

        // ── Control role ─────────────────────────────────────────────────────
        "control" => {
            tracing::info!("Starting Control Plane");

            let state_store = state_init(&state_cfg)
                .await
                .map_err(|e| anyhow::anyhow!("State store init failed: {}", e))?;

            tracing::info!("State store ready");

            // TODO: Start Control Plane services.
            //   - Initialize Room Manager (consumes state_store)
            //   - Initialize Subscription Engine (subscribe to Raft commits)
            //       let commit_rx = state_store.subscribe_commits();
            //   - Initialize Node Health Monitor (consumes SWIM death channel)
            //   - Start Admin API gRPC server
            let _ = state_store;
            tokio::signal::ctrl_c().await?;
        }

        // ── Full mode (dev) ───────────────────────────────────────────────────
        "full" => {
            tracing::info!("Starting Full mode (all roles)");

            let state_store = state_init(&state_cfg)
                .await
                .map_err(|e| anyhow::anyhow!("State store init failed: {}", e))?;

            tracing::info!("State store ready (full mode)");

            let gw_cfg      = default_gateway_config();
            let runtime_cfg = GatewayRuntimeConfig::from_config(&gw_cfg);

            let (room_mgr, sfu_pool, event_rx) =
                build_control_plane(state_store);

            tracing::info!(
                ws_port = gw_cfg.websocket_port,
                "full mode: WebSocket gateway starting"
            );

            sfu_cluster::gateway::spawn(runtime_cfg, room_mgr, sfu_pool, event_rx)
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
// Dev-mode wiring helpers
// ---------------------------------------------------------------------------

/// Construct control-plane services for dev / gateway mode.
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
        state_store.clone(),
        policy_client.clone(),
        relay_mgr,
        sfu_pool.clone(),
    ));

    let room_mgr = Arc::new(RoomManager::new(
        state_store,
        policy_client,
        sub_engine,
        sfu_pool.clone(),
    ));

    let event_rx = room_mgr.subscribe_events();
    (room_mgr, sfu_pool, event_rx)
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

