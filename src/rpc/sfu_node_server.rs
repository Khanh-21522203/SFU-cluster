//! Tonic server implementation of `SfuNodeControl`.
//!
//! Receives gRPC calls from the control plane (Subscription Engine, Room Manager)
//! and drives the local data-plane components:
//!
//! | RPC                  | Data-plane action                                    |
//! |----------------------|------------------------------------------------------|
//! | `SetSubscriptionTable` | Atomic swap of `SubscriptionTableHandle`           |
//! | `UpdateLayerConfig`    | In-place layer-config patch on the active snapshot  |
//! | `InitIce`              | Register ICE/DTLS session in `PeerTransportManager` |
//! | `TeardownPeer`         | Unregister ICE/DTLS session + free SRTP context     |
//!
//! # Wiring (in `main.rs`)
//!
//! ```rust,no_run
//! use sfu_cluster::rpc::sfu_node_server::SfuNodeControlServer;
//! use sfu_cluster::rpc::sfu_node_proto::sfu_node_control_server::SfuNodeControlServer as TonicSvc;
//! // ... construct table_handle, local_addr, dtls_cert, transport_mgr ...
//! # async fn example() -> anyhow::Result<()> {
//! # let (table_handle, local_addr, dtls_cert) = unimplemented!();
//! let server = SfuNodeControlServer::new(table_handle, local_addr, dtls_cert);
//! tonic::transport::Server::builder()
//!     .add_service(TonicSvc::new(server))
//!     .serve("0.0.0.0:5052".parse().unwrap())
//!     .await?;
//! # Ok(()) } ```

use std::net::SocketAddr;
use std::sync::Arc;
use tokio::sync::Mutex;
use tonic::{Request, Response, Status};

use crate::forwarding::subscription_table::{EgressEntry, SubscriptionTable, SubscriptionTableHandle};
use crate::transport::peer::{PeerTransportConfig, PeerTransportManager};
use crate::types::{LayerConfig, NodeId, PeerId, TransportKey};

use super::sfu_node_proto::sfu_node_control_server::SfuNodeControl;
use super::sfu_node_proto::*;

// ---------------------------------------------------------------------------
// Server struct
// ---------------------------------------------------------------------------

/// Tonic server that drives the local SFU data-plane from control-plane RPCs.
pub struct SfuNodeControlServer {
    /// Atomic handle to the active SubscriptionTable snapshot.
    table_handle:  Arc<SubscriptionTableHandle>,

    /// Transport manager — holds ICE/DTLS sessions per peer.
    /// `None` until wired by `ForwardingPipeline::set_transport_manager`.
    transport_mgr: Option<Arc<Mutex<PeerTransportManager>>>,

    /// Local UDP address used to build ICE candidates in `InitIce`.
    local_addr: SocketAddr,

    /// DTLS certificate shared by all peer sessions on this node.
    dtls_cert: Arc<dtls::crypto::Certificate>,
}

impl SfuNodeControlServer {
    /// Create the server.
    ///
    /// `local_addr` is the UDP address the SFU is bound to.
    /// The DTLS certificate should be pre-generated once at startup and shared.
    pub fn new(
        table_handle: Arc<SubscriptionTableHandle>,
        local_addr:   SocketAddr,
        dtls_cert:    Arc<dtls::crypto::Certificate>,
    ) -> Self {
        Self {
            table_handle,
            transport_mgr: None,
            local_addr,
            dtls_cert,
        }
    }

    /// Wire the `PeerTransportManager` after the pipeline is set up.
    pub fn set_transport_manager(&mut self, mgr: Arc<Mutex<PeerTransportManager>>) {
        self.transport_mgr = Some(mgr);
    }
}

// ---------------------------------------------------------------------------
// Helper: proto → domain type conversions
// ---------------------------------------------------------------------------

fn layer_from_proto(pb: Option<LayerConfigPb>) -> LayerConfig {
    pb.map(|l| LayerConfig { spatial: l.spatial as u8, temporal: l.temporal as u8 })
        .unwrap_or(LayerConfig { spatial: 2, temporal: 2 })
}

fn egress_entry_from_proto(pb: EgressEntryPb) -> EgressEntry {
    let peer_addr: Option<SocketAddr> = if pb.peer_addr.is_empty() {
        None
    } else {
        pb.peer_addr.parse().ok()
    };
    let relay_node = if pb.relay_node.is_empty() {
        None
    } else {
        Some(crate::types::NodeId(pb.relay_node))
    };

    EgressEntry {
        subscriber_id:    PeerId(pb.subscriber_id),
        transport_key:    TransportKey(pb.transport_key),
        simulcast_config: layer_from_proto(pb.simulcast_config),
        max_bitrate_kbps: pb.max_bitrate_kbps,
        active:           pb.active,
        ssrc_remap:       pb.ssrc_remap,
        peer_addr,
        relay_node,
    }
}

fn internal_err(msg: impl std::fmt::Display) -> Status {
    Status::internal(msg.to_string())
}

// ---------------------------------------------------------------------------
// SfuNodeControl trait implementation
// ---------------------------------------------------------------------------

#[tonic::async_trait]
impl SfuNodeControl for SfuNodeControlServer {
    // ── SetSubscriptionTable ─────────────────────────────────────────────────

    async fn set_subscription_table(
        &self,
        request: Request<SetSubscriptionTableRequest>,
    ) -> Result<Response<SetSubscriptionTableResponse>, Status> {
        let req = request.into_inner();
        let incoming_version = req.version;

        // Version guard: ignore stale pushes.
        let current_version = self.table_handle.current_version();
        if incoming_version <= current_version {
            tracing::debug!(
                node_id = %req.node_id,
                incoming = incoming_version,
                current  = current_version,
                "SetSubscriptionTable: stale version — ignored"
            );
            return Ok(Response::new(SetSubscriptionTableResponse {
                applied_version: current_version,
                was_stale:       true,
            }));
        }

        // Build the new SubscriptionTable from proto entries.
        let mut entries = std::collections::HashMap::new();
        for ssrc_list in req.ssrc_entries {
            let egress: Vec<EgressEntry> = ssrc_list
                .entries
                .into_iter()
                .map(egress_entry_from_proto)
                .collect();
            entries.insert(ssrc_list.ssrc, egress);
        }

        let new_table = SubscriptionTable {
            version: incoming_version,
            entries,
        };

        self.table_handle.swap(new_table);

        tracing::info!(
            node_id = %req.node_id,
            version = incoming_version,
            "SetSubscriptionTable: applied"
        );

        Ok(Response::new(SetSubscriptionTableResponse {
            applied_version: incoming_version,
            was_stale:       false,
        }))
    }

    // ── UpdateLayerConfig ────────────────────────────────────────────────────

    async fn update_layer_config(
        &self,
        request: Request<UpdateLayerConfigRequest>,
    ) -> Result<Response<AckResponse>, Status> {
        let req = request.into_inner();
        let subscriber_id = PeerId(req.subscriber_id);
        let new_layer = layer_from_proto(req.new_layer);

        self.table_handle.update_layer_config(&subscriber_id, req.ssrc, new_layer);

        tracing::debug!(
            %subscriber_id,
            ssrc      = req.ssrc,
            spatial   = new_layer.spatial,
            temporal  = new_layer.temporal,
            "UpdateLayerConfig: applied"
        );

        Ok(Response::new(AckResponse { ok: true, error_detail: String::new() }))
    }

    // ── InitIce ──────────────────────────────────────────────────────────────

    async fn init_ice(
        &self,
        request: Request<InitIceRequest>,
    ) -> Result<Response<InitIceResponse>, Status> {
        let req = request.into_inner();
        let peer_id = PeerId(req.peer_id.clone());

        let mgr = self.transport_mgr.as_ref().ok_or_else(|| {
            Status::unavailable("PeerTransportManager not wired — InitIce cannot proceed")
        })?;

        // Derive a stable TransportKey from the peer_id hash.
        let transport_key = peer_id_to_transport_key(&peer_id);

        // Register the transport. If already registered (duplicate call), skip.
        {
            let mut mgr_guard = mgr.lock().await;
            if !mgr_guard.contains(transport_key) {
                let config = PeerTransportConfig {
                    certificate:    self.dtls_cert.clone(),
                    local_pwd:      generate_ice_pwd(),
                    is_dtls_client: false, // SFU is always DTLS server
                };
                mgr_guard.register(transport_key, config);
            }
        }

        tracing::info!(
            peer_id = %req.peer_id,
            transport_key = transport_key.0,
            "InitIce: transport registered"
        );

        // Build stub answer SDP + candidates.
        // TODO(gateway): replace with real ICE agent offer/answer negotiation.
        let local_ip = self.local_addr.ip();
        let local_port = self.local_addr.port();
        let answer_sdp = format!(
            "v=0\r\no=- {tk} 0 IN IP4 {ip}\r\ns=-\r\nt=0 0\r\n",
            tk = transport_key.0,
            ip = local_ip,
        );
        let ice_candidates = vec![
            format!(
                "candidate:1 1 UDP 2130706431 {ip} {port} typ host",
                ip = local_ip,
                port = local_port,
            ),
        ];

        Ok(Response::new(InitIceResponse { answer_sdp, ice_candidates }))
    }

    // ── TeardownPeer ─────────────────────────────────────────────────────────

    async fn teardown_peer(
        &self,
        request: Request<TeardownPeerRequest>,
    ) -> Result<Response<AckResponse>, Status> {
        let req = request.into_inner();
        let peer_id = PeerId(req.peer_id.clone());
        let transport_key = peer_id_to_transport_key(&peer_id);

        if let Some(ref mgr) = self.transport_mgr {
            mgr.lock().await.unregister(transport_key);
            tracing::info!(
                peer_id = %req.peer_id,
                transport_key = transport_key.0,
                "TeardownPeer: transport unregistered"
            );
        } else {
            tracing::warn!(peer_id = %req.peer_id, "TeardownPeer: no transport manager");
        }

        Ok(Response::new(AckResponse { ok: true, error_detail: String::new() }))
    }

    // ── AddIceCandidate ──────────────────────────────────────────────────────

    async fn add_ice_candidate(
        &self,
        request: Request<AddIceCandidateRequest>,
    ) -> Result<Response<AckResponse>, Status> {
        let req = request.into_inner();
        // TODO(gateway): feed candidate into the live ICE agent for peer_id.
        // Full trickle-ICE accumulation into PeerTransportManager is P2.
        tracing::debug!(
            peer_id   = %req.peer_id,
            candidate = %req.candidate,
            "AddIceCandidate: received (no-op stub — P2)"
        );
        Ok(Response::new(AckResponse { ok: true, error_detail: String::new() }))
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Derive a stable `TransportKey` from a `PeerId` by hashing.
///
/// Uses a simple FNV-1a hash to map an arbitrary peer_id string to a u32.
/// Collisions are astronomically unlikely for normal peer counts.
fn peer_id_to_transport_key(peer_id: &PeerId) -> TransportKey {
    let mut hash: u32 = 2_166_136_261;
    for byte in peer_id.0.bytes() {
        hash ^= byte as u32;
        hash = hash.wrapping_mul(16_777_619);
    }
    TransportKey(hash)
}

/// Generate a random 22-character ICE password (RFC 5245 §15.4 minimum 22 chars).
fn generate_ice_pwd() -> String {
    use std::time::{SystemTime, UNIX_EPOCH};
    // In production replace with `rand::thread_rng().sample_iter(Alphanumeric)`.
    // For now, derive from timestamp to avoid a `rand` dependency.
    let t = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .subsec_nanos();
    format!("{:022x}", t as u64 * 0x_6c62_272e_07bb_0142)
}
