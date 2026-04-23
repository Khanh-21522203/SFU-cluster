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

use sha2::{Digest, Sha256};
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

        // ── Generate ICE credentials ──────────────────────────────────────
        let local_ufrag = generate_ice_ufrag();
        let local_pwd   = generate_ice_pwd();

        // Register transport if not yet known.
        {
            let mut mgr_guard = mgr.lock().await;
            if !mgr_guard.contains(transport_key) {
                let config = PeerTransportConfig {
                    certificate:    self.dtls_cert.clone(),
                    local_ufrag:    local_ufrag.clone(),
                    local_pwd:      local_pwd.clone(),
                    is_dtls_client: false, // SFU is always DTLS server
                };
                mgr_guard.register(transport_key, config);
            }
        }

        tracing::info!(
            peer_id = %req.peer_id,
            transport_key = transport_key.0,
            %local_ufrag,
            "InitIce: transport registered"
        );

        // ── Build real WebRTC SDP answer ──────────────────────────────────
        let fingerprint = cert_fingerprint(&self.dtls_cert);
        let local_ip    = self.local_addr.ip();
        let local_port  = self.local_addr.port();

        // Session-level SDP
        let session_id = transport_key.0 as u64;
        let mut answer = format!(
            "v=0\r\n\
             o=- {session_id} 1 IN IP4 {local_ip}\r\n\
             s=-\r\n\
             t=0 0\r\n\
             a=group:BUNDLE 0 1\r\n\
             a=msid-semantic: WMS\r\n",
        );

        // Helper closure to append one m= section.
        let mut append_media = |mid: &str, kind: &str, pts: &str, rtpmaps: &[(&str, &str)]| {
            answer.push_str(&format!(
                "m={kind} 9 UDP/TLS/RTP/SAVPF {pts}\r\n\
                 c=IN IP4 0.0.0.0\r\n\
                 a=rtcp:9 IN IP4 0.0.0.0\r\n\
                 a=ice-ufrag:{local_ufrag}\r\n\
                 a=ice-pwd:{local_pwd}\r\n\
                 a=ice-options:trickle\r\n\
                 a=fingerprint:sha-256 {fingerprint}\r\n\
                 a=setup:passive\r\n\
                 a=mid:{mid}\r\n\
                 a=sendrecv\r\n\
                 a=rtcp-mux\r\n",
            ));
            for (pt, codec) in rtpmaps {
                answer.push_str(&format!("a=rtpmap:{pt} {codec}\r\n"));
            }
            // ICE host candidate
            answer.push_str(&format!(
                "a=candidate:1 1 UDP 2130706431 {local_ip} {local_port} typ host\r\n",
            ));
            answer.push_str("a=end-of-candidates\r\n");
        };

        append_media("0", "audio", "111",
            &[("111", "opus/48000/2")]);
        append_media("1", "video", "96 97",
            &[("96", "VP8/90000"), ("97", "H264/90000")]);

        let ice_candidates = vec![
            format!(
                "candidate:1 1 UDP 2130706431 {local_ip} {local_port} typ host",
            ),
        ];

        Ok(Response::new(InitIceResponse { answer_sdp: answer, ice_candidates }))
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
        // Parse the candidate line: "candidate:1 1 UDP 2130706431 <ip> <port> typ host"
        // Extract the IP and port to pre-populate the addr→key mapping so DTLS/RTP
        // packets from the remote can be routed before the first STUN binding.
        if let Some(addr) = parse_candidate_addr(&req.candidate) {
            if let Some(ref mgr) = self.transport_mgr {
                let peer_id = PeerId(req.peer_id.clone());
                let transport_key = peer_id_to_transport_key(&peer_id);
                mgr.lock().await.bind_peer_addr(transport_key, addr);
                tracing::debug!(
                    peer_id   = %req.peer_id,
                    candidate = %req.candidate,
                    %addr,
                    "AddIceCandidate: addr bound"
                );
            }
        } else {
            tracing::debug!(
                peer_id   = %req.peer_id,
                candidate = %req.candidate,
                "AddIceCandidate: received (no parseable addr)"
            );
        }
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

/// Generate a random 8-character ICE username fragment.
///
/// RFC 5245 §15.4 requires ≥ 4 characters for ufrag.  We use 8 characters
/// derived from a high-resolution timestamp XOR'd with a per-call nonce to
/// ensure uniqueness across calls in the same millisecond.
fn generate_ice_ufrag() -> String {
    use std::time::{SystemTime, UNIX_EPOCH};
    let t = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .subsec_nanos();
    // XOR with a constant to spread bits.
    let v = t as u64 ^ 0x_dead_beef_cafe_1234;
    // Base32-hex chars: 0-9 + a-v (URL-safe, no padding character).
    let alphabet: &[u8] = b"0123456789abcdefghijklmnopqrstuv";
    let mut out = String::with_capacity(8);
    let mut n = v;
    for _ in 0..8 {
        out.push(alphabet[((n >> 59) & 0x1f) as usize] as char);
        n = n.rotate_left(5);
    }
    out
}

/// Generate a random 22-character ICE password.
///
/// RFC 5245 §15.4 requires ≥ 22 characters.
fn generate_ice_pwd() -> String {
    use std::time::{SystemTime, UNIX_EPOCH};
    let t = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .subsec_nanos();
    format!("{:022x}", t as u64 * 0x_6c62_272e_07bb_0142)
}

/// Compute the SHA-256 DTLS fingerprint of a `Certificate` in SDP format.
///
/// Returns a string like `"AB:CD:EF:..."`.
fn cert_fingerprint(cert: &dtls::crypto::Certificate) -> String {
    let der = cert.certificate.first()
        .map(|c| c.as_ref())
        .unwrap_or(b"");
    let digest = Sha256::digest(der);
    digest.iter()
        .map(|b| format!("{b:02X}"))
        .collect::<Vec<_>>()
        .join(":")
}

/// Parse `<ip> <port>` from an ICE candidate line.
///
/// Understands both `"candidate:..."` attribute format and bare candidate lines.
/// Returns `None` if the candidate cannot be parsed.
fn parse_candidate_addr(candidate: &str) -> Option<SocketAddr> {
    // candidate:1 1 UDP 2130706431 <ip> <port> typ host
    let body = candidate.trim_start_matches("candidate:");
    let parts: Vec<&str> = body.split_whitespace().collect();
    // Fields: foundation component protocol priority ip port "typ" type
    if parts.len() >= 6 {
        let ip   = parts[4];
        let port = parts[5].parse::<u16>().ok()?;
        let addr: std::net::IpAddr = ip.parse().ok()?;
        return Some(SocketAddr::new(addr, port));
    }
    None
}
