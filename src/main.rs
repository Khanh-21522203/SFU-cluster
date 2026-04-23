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

    /// Node role: UDP media address (bind + advertise)
    #[arg(long, default_value = "0.0.0.0:5000")]
    node_udp_addr: String,

    /// Node role: gRPC control endpoint
    #[arg(long, default_value = "0.0.0.0:5052")]
    node_grpc_addr: String,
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

            // ── Local address ─────────────────────────────────────────────
            let local_addr: SocketAddr = cli.node_udp_addr.parse()
                .map_err(|e| anyhow::anyhow!("Invalid --node-udp-addr '{}': {}", cli.node_udp_addr, e))?;

            // ── UDP Socket ────────────────────────────────────────────────
            let udp_socket = Arc::new(
                tokio::net::UdpSocket::bind(local_addr).await
                    .map_err(|e| anyhow::anyhow!("UDP bind {}: {}", local_addr, e))?
            );
            tracing::info!(%local_addr, "UDP socket bound");

            // ── DTLS Certificate (shared across all peer sessions) ────────
            let dtls_cert = Arc::new(
                dtls::crypto::Certificate::generate_self_signed(
                    vec!["sfu-node.internal".to_string()]
                ).map_err(|e| anyhow::anyhow!("DTLS cert gen: {}", e))?
            );
            tracing::info!("DTLS certificate generated");

            // ── Forwarding data-plane components ──────────────────────────
            let table_handle = Arc::new(
                sfu_cluster::forwarding::subscription_table::SubscriptionTableHandle::default()
            );
            let srtp_pool = Arc::new(
                sfu_cluster::forwarding::srtp::SrtpSessionPool::new(256)
            );

            // UdpSender backed by the real socket.
            let udp_sender: Arc<dyn sfu_cluster::forwarding::router::UdpSender> =
                Arc::new(node::SocketUdpSender(Arc::clone(&udp_socket)));

            // ── PeerTransportManager ──────────────────────────────────────
            let (transport_mgr, event_rx) =
                sfu_cluster::transport::PeerTransportManager::new(local_addr, 256);
            let transport_arc = Arc::new(tokio::sync::Mutex::new(transport_mgr));

            // ── ForwardingPipeline ────────────────────────────────────────
            let mut pipeline = sfu_cluster::forwarding::pipeline::ForwardingPipeline::with_config(
                Arc::clone(&table_handle),
                0,
                Arc::clone(&udp_sender),
                sfu_cluster::forwarding::router::ForwardingMetrics::default(),
                sfu_cluster::forwarding::pipeline::ExtmapConfig::default(),
            );
            pipeline.set_transport_manager_arc(Arc::clone(&transport_arc));

            // ── TransportEvent loop ───────────────────────────────────────
            // Handles three event types:
            //   PeerAddrResolved → bind_peer_addr (DTLS routing) +
            //                      update_peer_addr (enables UDP egress to subscriber)
            //   DtlsEstablished  → register_session (enables SRTP decrypt/encrypt)
            //   TransportFailed  → logged; session cleanup left to gRPC teardown
            {
                let transport_arc2 = Arc::clone(&transport_arc);
                let srtp_pool2     = Arc::clone(&srtp_pool);
                let table_handle2  = Arc::clone(&table_handle);
                tokio::spawn(async move {
                    let mut rx = event_rx;
                    while let Some(ev) = rx.recv().await {
                        use sfu_cluster::transport::TransportEvent;
                        match ev {
                            TransportEvent::PeerAddrResolved { transport_key, peer_addr } => {
                                // Update transport routing map (DTLS/RTP demux).
                                transport_arc2.lock().await.bind_peer_addr(transport_key, peer_addr);
                                // Update subscription table so the router can send RTP.
                                table_handle2.update_peer_addr(transport_key, peer_addr);
                                tracing::info!(transport_key = transport_key.0, %peer_addr,
                                    "node: ICE resolved — UDP egress enabled");
                            }
                            TransportEvent::DtlsEstablished { transport_key, key_material } => {
                                srtp_pool2.register_session(transport_key, &key_material);
                                tracing::info!(transport_key = transport_key.0,
                                    "node: SRTP session registered");
                            }
                            TransportEvent::TransportFailed { transport_key, reason } => {
                                tracing::warn!(transport_key = transport_key.0, %reason,
                                    "node: transport failed");
                            }
                        }
                    }
                });
            }

            // ── gRPC SfuNodeControlServer ─────────────────────────────────
            let grpc_addr: SocketAddr = cli.node_grpc_addr.parse()
                .map_err(|e| anyhow::anyhow!("Invalid --node-grpc-addr '{}': {}", cli.node_grpc_addr, e))?;

            let mut grpc_server = sfu_cluster::rpc::sfu_node_server::SfuNodeControlServer::new(
                Arc::clone(&table_handle),
                local_addr,
                Arc::clone(&dtls_cert),
            );
            grpc_server.set_transport_manager(Arc::clone(&transport_arc));

            // ── UDP receive loop ──────────────────────────────────────────
            // Demux inbound packets: STUN → ufrag routing; DTLS/RTP → addr routing.
            {
                let socket2: Arc<tokio::net::UdpSocket> = Arc::clone(&udp_socket);
                let transport_arc3 = Arc::clone(&transport_arc);
                let udp_sender2    = Arc::clone(&udp_sender);
                let pipeline_arc   = Arc::new(pipeline);

                tokio::spawn(async move {
                    let mut buf = vec![0u8; 65535];
                    loop {
                        let (n, src) = match socket2.recv_from(&mut buf).await {
                            Ok(v) => v,
                            Err(e) => {
                                tracing::error!("UDP recv error: {}", e);
                                break;
                            }
                        };
                        let data: bytes::Bytes = bytes::Bytes::copy_from_slice(&buf[..n]);

                        use sfu_cluster::forwarding::pipeline::classify_packet;
                        use sfu_cluster::forwarding::pipeline::PacketKind;

                        match classify_packet(&data) {
                            PacketKind::Stun => {
                                // Route by ufrag embedded in USERNAME attribute.
                                transport_arc3.lock().await
                                    .handle_stun_any(&data, src, Arc::clone(&udp_sender2));
                            }
                            PacketKind::Dtls => {
                                // Route by source address (populated on PeerAddrResolved).
                                let key = transport_arc3.lock().await.key_for_addr(src);
                                if let Some(key) = key {
                                    transport_arc3.lock().await.handle_dtls(key, &data);
                                } else {
                                    tracing::trace!(%src, "DTLS from unknown peer — discarding");
                                }
                            }
                            PacketKind::Rtp | PacketKind::Rtcp => {
                                // Route by source address.
                                let key = transport_arc3.lock().await.key_for_addr(src);
                                if let Some(key) = key {
                                    pipeline_arc.process_rtp_rtcp(key, data);
                                } else {
                                    tracing::trace!(%src, "RTP/RTCP from unknown peer — discarding");
                                }
                            }
                            PacketKind::Unknown => {
                                tracing::trace!(%src, "Unknown packet type — discarding");
                            }
                        }
                    }
                });
            }

            // ── Serve gRPC ────────────────────────────────────────────────
            tracing::info!(%grpc_addr, "SFU Node gRPC server starting");
            tonic::transport::Server::builder()
                .add_service(
                    sfu_cluster::rpc::sfu_node_proto::sfu_node_control_server::SfuNodeControlServer::new(grpc_server)
                )
                .serve(grpc_addr)
                .await
                .map_err(|e| anyhow::anyhow!("Node gRPC server error: {}", e))?;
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

// ---------------------------------------------------------------------------
// node — helper types for the SFU Node role
// ---------------------------------------------------------------------------

mod node {
    use std::net::SocketAddr;
    use std::sync::Arc;

    /// A [`UdpSender`] backed by a real `tokio::net::UdpSocket`.
    ///
    /// Used by the node role to send STUN responses and RTCP feedback over the
    /// shared UDP socket without holding the socket exclusively.
    pub struct SocketUdpSender(pub Arc<tokio::net::UdpSocket>);

    impl sfu_cluster::forwarding::router::UdpSender for SocketUdpSender {
        fn send(&self, addr: SocketAddr, data: &[u8]) {
            let socket = Arc::clone(&self.0);
            let bytes  = bytes::Bytes::copy_from_slice(data);
            tokio::spawn(async move {
                if let Err(e) = socket.send_to(&bytes, addr).await {
                    tracing::warn!(%addr, "node: UDP send error: {}", e);
                }
            });
        }
    }
}
