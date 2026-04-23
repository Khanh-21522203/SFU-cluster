//! PeerTransport — ICE/DTLS state machine for one WebRTC peer session.
//!
//! # Lifecycle
//!
//! ```text
//! PeerTransportManager::register(transport_key, config)
//!   → PeerTransport created (state: Connecting)
//!
//! handle_stun(transport_key, data, src_addr)
//!   → STUN Binding Request responded to
//!   → state: Connecting → DtlsHandshaking
//!   → emits: TransportEvent::PeerAddrResolved
//!
//! handle_dtls(transport_key, data)
//!   → bytes fed to DTLSConn via UdpChannelConn
//!   → on handshake complete: SRTP keys extracted via RFC 5705 PRF
//!   → state: DtlsHandshaking → Established
//!   → emits: TransportEvent::DtlsEstablished { key_material }
//! ```
//!
//! # SRTP Key Material
//!
//! After the DTLS handshake we derive SRTP keys using the RFC 5705
//! TLS exporter with label `"EXTRACTOR-dtls_srtp"`.  Output is 60 bytes:
//! `client_key(16) ‖ server_key(16) ‖ client_salt(14) ‖ server_salt(14)`.
//! This is consumed by `srtp_pool.register_session()`.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;

use hmac::{Hmac, Mac};
use sha2::Sha256;
use tokio::sync::mpsc;

use dtls::{
    config::{Config, ExtendedMasterSecretType},
    conn::DTLSConn,
    crypto::Certificate,
    extension::extension_use_srtp::SrtpProtectionProfile,
};

use crate::forwarding::router::UdpSender;
use crate::transport::conn::UdpChannelConn;
use crate::transport::stun;
use crate::types::TransportKey;

// ---------------------------------------------------------------------------
// Types
// ---------------------------------------------------------------------------

type HmacSha256 = Hmac<Sha256>;

/// RFC 5705 label for DTLS-SRTP key material export.
const SRTP_EXTRACTOR_LABEL: &str = "EXTRACTOR-dtls_srtp";

/// Key material length: 2 × (16b AES-128 key + 14b HMAC-SHA1 salt) = 60 bytes.
const SRTP_KEY_MATERIAL_LEN: usize = 60;

// ---------------------------------------------------------------------------
// Public configuration
// ---------------------------------------------------------------------------

/// Configuration for one peer's transport session.
/// Configuration for one peer's transport session.
///
/// Created by the gateway/signaling layer after SDP negotiation completes.
#[derive(Clone)]
pub struct PeerTransportConfig {
    /// DTLS certificate for this SFU node (shared across all sessions).
    pub certificate:    Arc<Certificate>,
    /// ICE username fragment for this session (our local ufrag).
    ///
    /// The browser sends `USERNAME = "{local_ufrag}:{remote_ufrag}"` in ICE
    /// Binding Requests.  We index this to route STUN to the right peer.
    pub local_ufrag:    String,
    /// ICE password for this session (our local password — used for HMAC in STUN responses).
    pub local_pwd:      String,
    /// Whether this SFU is the DTLS client (`true`) or server (`false`).
    ///
    /// Typically `false` (SFU = DTLS server) because the SDP uses `a=setup:actpass`
    /// and browsers default to DTLS client.
    pub is_dtls_client: bool,
}

// ---------------------------------------------------------------------------
// Transport events
// ---------------------------------------------------------------------------

/// Events emitted by the transport layer to the forwarding / control plane.
#[derive(Debug, Clone)]
pub enum TransportEvent {
    /// ICE connectivity check completed — peer address resolved.
    ///
    /// Update `EgressEntry.peer_addr` for this transport key in the SubscriptionTable.
    PeerAddrResolved {
        transport_key: TransportKey,
        peer_addr:     SocketAddr,
    },

    /// DTLS handshake completed — SRTP keying material ready.
    ///
    /// Call `srtp_pool.register_session(transport_key, &key_material)`.
    ///
    /// `key_material` is 60 bytes (RFC 5705 `EXTRACTOR-dtls_srtp` export):
    /// `client_key(16) ‖ server_key(16) ‖ client_salt(14) ‖ server_salt(14)`.
    DtlsEstablished {
        transport_key: TransportKey,
        key_material:  Vec<u8>,
    },

    /// Transport failed (DTLS error, ICE timeout, etc.).
    TransportFailed {
        transport_key: TransportKey,
        reason:        String,
    },
}

// ---------------------------------------------------------------------------
// Internal state machine
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq)]
enum TransportState {
    Connecting,
    DtlsHandshaking,
    Established,
    Failed,
}

struct PeerTransport {
    state:         TransportState,
    config:        PeerTransportConfig,
    peer_addr:     Option<SocketAddr>,
    /// DTLS ingress channel — feed raw DTLS records here.
    dtls_feed:     Option<mpsc::Sender<Vec<u8>>>,
    event_tx:      mpsc::Sender<TransportEvent>,
    transport_key: TransportKey,
}

impl PeerTransport {
    fn new(
        transport_key: TransportKey,
        config:        PeerTransportConfig,
        event_tx:      mpsc::Sender<TransportEvent>,
    ) -> Self {
        Self {
            state: TransportState::Connecting,
            config,
            peer_addr: None,
            dtls_feed: None,
            event_tx,
            transport_key,
        }
    }

    // -----------------------------------------------------------------------
    // STUN / ICE
    // -----------------------------------------------------------------------

    fn handle_stun(
        &mut self,
        data:       &[u8],
        src_addr:   SocketAddr,
        udp_sender: Arc<dyn UdpSender>,
        local_addr: SocketAddr,
    ) {
        if self.state == TransportState::Established
            || self.state == TransportState::Failed
        {
            return;
        }

        let Some(req) = stun::parse_binding_request(data) else { return };

        // Send Binding Success Response.
        let resp = stun::build_binding_response(
            &req.transaction_id,
            src_addr,
            &self.config.local_pwd,
        );
        udp_sender.send(src_addr, &resp);
        tracing::debug!(transport_key = self.transport_key.0, %src_addr, "STUN binding");

        // First successful binding → transition to DTLS.
        if self.state == TransportState::Connecting {
            self.peer_addr = Some(src_addr);
            self.state     = TransportState::DtlsHandshaking;
            let _ = self.event_tx.try_send(TransportEvent::PeerAddrResolved {
                transport_key: self.transport_key,
                peer_addr:     src_addr,
            });
            tracing::info!(
                transport_key = self.transport_key.0,
                %src_addr,
                "ICE resolved — starting DTLS"
            );
            self.spawn_dtls_task(src_addr, local_addr, udp_sender);
        }
    }

    // -----------------------------------------------------------------------
    // DTLS byte injection
    // -----------------------------------------------------------------------

    fn feed_dtls(&self, data: &[u8]) {
        if let Some(ref tx) = self.dtls_feed {
            let _ = tx.try_send(data.to_vec());
        }
    }

    // -----------------------------------------------------------------------
    // DTLS handshake task
    // -----------------------------------------------------------------------

    fn spawn_dtls_task(
        &mut self,
        peer_addr:  SocketAddr,
        local_addr: SocketAddr,
        udp_sender: Arc<dyn UdpSender>,
    ) {
        let (conn, egress_rx) = UdpChannelConn::new(local_addr, peer_addr, 64);
        self.dtls_feed = Some(conn.ingress_tx.clone());

        // Spawn the DTLS egress forwarder FIRST so that the DTLS engine's
        // initial ClientHello records are consumed immediately when the
        // handshake task starts. Without this, DTLSConn::new() blocks
        // forever because its send() call on UdpChannelConn fills the
        // bounded channel with no reader on the other end.
        let udp_fwd = udp_sender.clone();
        tokio::spawn(async move {
            let mut rx = egress_rx;
            while let Some(buf) = rx.recv().await {
                udp_fwd.send(peer_addr, &buf);
            }
        });

        let cert      = self.config.certificate.clone();
        let is_client = self.config.is_dtls_client;
        let event_tx  = self.event_tx.clone();
        let tk        = self.transport_key;

        tokio::spawn(async move {
            let dtls_config = Config {
                certificates: vec![(*cert).clone()],
                extended_master_secret: ExtendedMasterSecretType::Disable,
                srtp_protection_profiles: vec![
                    SrtpProtectionProfile::Srtp_Aes128_Cm_Hmac_Sha1_80,
                ],
                // In WebRTC, browsers don't send a client certificate.
                // Peer cert verification happens at the SDP fingerprint layer.
                insecure_skip_verify: true,
                ..Default::default()
            };

            let dtls_conn = match DTLSConn::new(conn, dtls_config, is_client, None).await {
                Ok(c)  => c,
                Err(e) => {
                    tracing::warn!(transport_key = tk.0, error = %e, "DTLS handshake failed");
                    let _ = event_tx.send(TransportEvent::TransportFailed {
                        transport_key: tk,
                        reason: e.to_string(),
                    }).await;
                    return;
                }
            };
            tracing::info!(transport_key = tk.0, "DTLS handshake complete");

            // Extract SRTP key material via RFC 5705 (manual PRF since dtls
            // does not expose export_keying_material publicly).
            let state = dtls_conn.connection_state().await;
            let key_log = match state.key_log_data() {
                Ok(kl) => kl,
                Err(e) => {
                    tracing::error!(transport_key = tk.0, error = %e, "key_log_data failed");
                    let _ = event_tx.send(TransportEvent::TransportFailed {
                        transport_key: tk,
                        reason: format!("key_log: {e}"),
                    }).await;
                    return;
                }
            };

            let material = derive_srtp_key_material(
                is_client,
                &key_log.master_secret,
                &key_log.local_random,
                &key_log.remote_random,
                SRTP_KEY_MATERIAL_LEN,
            );

            tracing::info!(
                transport_key = tk.0,
                "SRTP key material derived ({} bytes)",
                material.len()
            );
            let _ = event_tx.send(TransportEvent::DtlsEstablished {
                transport_key: tk,
                key_material:  material,
            }).await;
        });
    }
}

// ---------------------------------------------------------------------------
// RFC 5705 key material derivation
//
// derive_srtp_key_material(is_client, master_secret, local_random, remote_random, len)
//   → P_SHA256(master_secret, "EXTRACTOR-dtls_srtp" ‖ client_random ‖ server_random, len)
//
// RFC 5246 §5 TLS 1.2 PRF: P_SHA256.
// RFC 5705 §4 key exporter definition.
// ---------------------------------------------------------------------------

fn derive_srtp_key_material(
    is_client:     bool,
    master_secret: &[u8],
    local_random:  &[u8],
    remote_random: &[u8],
    len:           usize,
) -> Vec<u8> {
    // client_random = local if we are the client, else remote.
    let (client_random, server_random) = if is_client {
        (local_random,  remote_random)
    } else {
        (remote_random, local_random)
    };

    // seed = label ‖ client_random ‖ server_random
    let label = SRTP_EXTRACTOR_LABEL.as_bytes();
    let mut seed = Vec::with_capacity(label.len() + client_random.len() + server_random.len());
    seed.extend_from_slice(label);
    seed.extend_from_slice(client_random);
    seed.extend_from_slice(server_random);

    p_sha256(master_secret, &seed, len)
}

/// RFC 5246 §5 P_hash, specialised to SHA-256.
fn p_sha256(secret: &[u8], seed: &[u8], len: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(len + 32);
    let mut a = hmac_sha256(secret, seed); // A(1) = HMAC_SHA256(secret, seed)
    while out.len() < len {
        // H(A(i) || seed)
        let mut data = Vec::with_capacity(a.len() + seed.len());
        data.extend_from_slice(&a);
        data.extend_from_slice(seed);
        out.extend_from_slice(&hmac_sha256(secret, &data));
        // A(i+1) = HMAC_SHA256(secret, A(i))
        a = hmac_sha256(secret, &a);
    }
    out.truncate(len);
    out
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut mac = HmacSha256::new_from_slice(key).expect("HMAC accepts any key length");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

// ---------------------------------------------------------------------------
// PeerTransportManager — public entry point
// ---------------------------------------------------------------------------

/// Manages all active peer transport sessions on this SFU node.
pub struct PeerTransportManager {
    transports:   HashMap<TransportKey, PeerTransport>,
    event_tx:     mpsc::Sender<TransportEvent>,
    local_addr:   SocketAddr,
    /// ICE ufrag → TransportKey routing table.
    /// Populated by `register()`, used by `handle_stun_any()`.
    ufrag_to_key: HashMap<String, TransportKey>,
    /// SocketAddr → TransportKey routing table.
    /// Populated by `bind_peer_addr()` on `PeerAddrResolved`; used for DTLS/RTP routing.
    addr_to_key:  HashMap<SocketAddr, TransportKey>,
}

impl PeerTransportManager {
    /// Create a new manager.
    ///
    /// Returns `(manager, event_receiver)`.  The caller must consume the receiver
    /// and act on `PeerAddrResolved` / `DtlsEstablished` / `TransportFailed` events.
    pub fn new(
        local_addr:     SocketAddr,
        event_capacity: usize,
    ) -> (Self, mpsc::Receiver<TransportEvent>) {
        let (tx, rx) = mpsc::channel(event_capacity);
        (
            Self {
                transports:   HashMap::new(),
                event_tx:     tx,
                local_addr,
                ufrag_to_key: HashMap::new(),
                addr_to_key:  HashMap::new(),
            },
            rx,
        )
    }

    /// Register a new peer transport session.
    ///
    /// Called by the gateway after SDP negotiation.  Also indexes
    /// `config.local_ufrag` for ufrag-based STUN routing.
    pub fn register(&mut self, transport_key: TransportKey, config: PeerTransportConfig) {
        self.ufrag_to_key.insert(config.local_ufrag.clone(), transport_key);
        self.transports.insert(
            transport_key,
            PeerTransport::new(transport_key, config, self.event_tx.clone()),
        );
        tracing::debug!(transport_key = transport_key.0, "transport: registered");
    }

    /// Remove a peer transport session on teardown.
    pub fn unregister(&mut self, transport_key: TransportKey) {
        // Also clean up routing tables.
        self.ufrag_to_key.retain(|_, v| *v != transport_key);
        self.addr_to_key.retain(|_, v| *v != transport_key);
        self.transports.remove(&transport_key);
        tracing::debug!(transport_key = transport_key.0, "transport: unregistered");
    }

    /// Returns true if a transport session for `transport_key` already exists.
    pub fn contains(&self, transport_key: TransportKey) -> bool {
        self.transports.contains_key(&transport_key)
    }

    /// Bind a resolved peer address to a `TransportKey`.
    ///
    /// Call this from the `PeerAddrResolved` event handler so that subsequent
    /// DTLS/RTP packets from `peer_addr` can be routed without STUN parsing.
    pub fn bind_peer_addr(&mut self, transport_key: TransportKey, peer_addr: SocketAddr) {
        self.addr_to_key.insert(peer_addr, transport_key);
    }

    /// Look up the `TransportKey` for an established peer address.
    ///
    /// Returns `None` until ICE has resolved (i.e. `PeerAddrResolved` has fired
    /// and `bind_peer_addr` has been called).
    pub fn key_for_addr(&self, addr: SocketAddr) -> Option<TransportKey> {
        self.addr_to_key.get(&addr).copied()
    }

    /// Handle an inbound STUN Binding Request by routing via the ICE ufrag.
    ///
    /// Parses the `USERNAME` attribute from the binding request.  The format
    /// is `"server_ufrag:client_ufrag"`; we extract the server ufrag (before
    /// `:`) and look up the matching `TransportKey` in `ufrag_to_key`.
    ///
    /// Returns `Some(TransportKey)` if routing succeeded, `None` if the ufrag
    /// is unknown (packet is discarded).
    pub fn handle_stun_any(
        &mut self,
        data:       &[u8],
        src_addr:   SocketAddr,
        udp_sender: Arc<dyn UdpSender>,
    ) -> Option<TransportKey> {
        let req = stun::parse_binding_request(data)?;
        // USERNAME = "server_ufrag:client_ufrag" → our ufrag is the first part.
        let username  = req.username.as_deref().unwrap_or("");
        let local_ufrag = username.split(':').next().unwrap_or("");
        let key = *self.ufrag_to_key.get(local_ufrag)?;
        if let Some(t) = self.transports.get_mut(&key) {
            t.handle_stun(data, src_addr, udp_sender, self.local_addr);
        }
        Some(key)
    }

    /// Handle an inbound STUN Binding Request with an explicit `TransportKey`.
    ///
    /// Called by `pipeline.rs` when the transport key is already known
    /// (e.g. per-peer ingress channel).
    pub fn handle_stun(
        &mut self,
        transport_key: TransportKey,
        data:          &[u8],
        src_addr:      SocketAddr,
        udp_sender:    Arc<dyn UdpSender>,
    ) {
        if let Some(t) = self.transports.get_mut(&transport_key) {
            t.handle_stun(data, src_addr, udp_sender, self.local_addr);
        }
    }

    /// Feed a raw DTLS record into the DTLS engine.
    ///
    /// Called by `pipeline.rs` when `classify_packet()` returns `PacketKind::Dtls`.
    pub fn handle_dtls(&self, transport_key: TransportKey, data: &[u8]) {
        if let Some(t) = self.transports.get(&transport_key) {
            t.feed_dtls(data);
        }
    }
}

// ---------------------------------------------------------------------------
// Unit tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::forwarding::router::NoopUdpSender;

    fn test_cert() -> Arc<Certificate> {
        Arc::new(
            Certificate::generate_self_signed(vec!["test-sfu".to_string()])
                .expect("generate test cert"),
        )
    }

    fn test_config(cert: Arc<Certificate>) -> PeerTransportConfig {
        PeerTransportConfig {
            certificate:    cert,
            local_ufrag:    "testufrag".to_string(),
            local_pwd:      "testpwd-twenty-four-chars".to_string(),
            is_dtls_client: false,
        }
    }

    #[test]
    fn register_and_unregister() {
        let local: SocketAddr = "127.0.0.1:9000".parse().unwrap();
        let (mut mgr, _rx) = PeerTransportManager::new(local, 16);
        let cert = test_cert();
        let tk   = TransportKey(1);
        mgr.register(tk, test_config(cert));
        assert!(mgr.transports.contains_key(&tk));
        mgr.unregister(tk);
        assert!(!mgr.transports.contains_key(&tk));
    }

    #[test]
    fn handle_stun_unknown_is_noop() {
        let local: SocketAddr = "127.0.0.1:9001".parse().unwrap();
        let (mut mgr, _rx) = PeerTransportManager::new(local, 16);
        mgr.handle_stun(
            TransportKey(99), &[], "127.0.0.1:5000".parse().unwrap(),
            Arc::new(NoopUdpSender),
        );
    }

    #[tokio::test]
    async fn stun_transitions_to_dtls_handshaking() {
        let local: SocketAddr = "127.0.0.1:9002".parse().unwrap();
        let peer:  SocketAddr = "192.168.1.100:54321".parse().unwrap();
        let (mut mgr, mut rx) = PeerTransportManager::new(local, 16);
        let tk = TransportKey(2);
        mgr.register(tk, test_config(test_cert()));

        // Minimal STUN Binding Request (header only).
        let req: Vec<u8> = {
            let mut m = Vec::with_capacity(20);
            m.extend_from_slice(&0x0001u16.to_be_bytes()); // Binding Request
            m.extend_from_slice(&0u16.to_be_bytes());      // body len = 0
            m.extend_from_slice(&0x2112A442u32.to_be_bytes()); // magic
            m.extend_from_slice(&[0u8; 12]);               // transaction ID
            m
        };

        mgr.handle_stun(tk, &req, peer, Arc::new(NoopUdpSender));

        let t = mgr.transports.get(&tk).unwrap();
        assert_eq!(t.state, TransportState::DtlsHandshaking);
        assert_eq!(t.peer_addr, Some(peer));

        if let Ok(ev) = rx.try_recv() {
            assert!(matches!(ev,
                TransportEvent::PeerAddrResolved { transport_key, peer_addr }
                if transport_key == tk && peer_addr == peer
            ));
        }
    }

    // -----------------------------------------------------------------------
    // P_SHA256 / key derivation
    // -----------------------------------------------------------------------

    #[test]
    fn p_sha256_output_length() {
        let out = p_sha256(b"secret", b"seed", 60);
        assert_eq!(out.len(), 60);
    }

    #[test]
    fn p_sha256_deterministic() {
        let a = p_sha256(b"key", b"data", 32);
        let b = p_sha256(b"key", b"data", 32);
        assert_eq!(a, b);
    }

    #[test]
    fn derive_srtp_key_material_correct_length() {
        let master_secret = vec![0u8; 48]; // DTLS master secret is 48 bytes
        let local_random  = vec![1u8; 32];
        let remote_random = vec![2u8; 32];
        let material = derive_srtp_key_material(
            true, &master_secret, &local_random, &remote_random, 60,
        );
        assert_eq!(material.len(), 60);
    }

    #[test]
    fn derive_srtp_client_vs_server_differ() {
        let ms = vec![0u8; 48];
        let lr = vec![1u8; 32];
        let rr = vec![2u8; 32];
        let client = derive_srtp_key_material(true,  &ms, &lr, &rr, 60);
        let server = derive_srtp_key_material(false, &ms, &lr, &rr, 60);
        assert_ne!(client, server, "client != server key material");
    }
}
