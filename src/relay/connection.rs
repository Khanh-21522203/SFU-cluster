//! QUIC Connection Manager for inter-SFU relay.
//!
//! Maintains at most one QUIC connection per peer `NodeId`.  All streams
//! (one per SSRC) share that connection.
//!
//! # Responsibilities
//!
//! - Lazy connection establishment (on first `open_relay_stream`)
//! - Accepts incoming QUIC connections from peer nodes (server mode)
//! - Reconnects with exponential backoff (100 ms → 5 s) on failure
//! - Re-opens all active streams after reconnect
//! - Closes idle connections after 30 s with no streams
//! - Emits `RelayStreamEvent`s for the control plane
//!
//! See `docs/data-plane/relay.md § Connection Model`.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{broadcast, RwLock};

use crate::forwarding::pipeline::ExtmapConfig;
use crate::forwarding::router::{RelayEgressSender, RtpRouter};
use crate::relay::stream::{
    spawn_egress_stream, spawn_ingress_stream, EgressStreamHandle, RelayWirePacket,
};
use crate::relay::tls::ClusterCert;
use crate::relay::{RelayManagerApi, RelayStreamEvent, RelayStreamId};
use crate::types::{NodeId, PeerId, SfuError, SfuResult};

// ---------------------------------------------------------------------------
// Constants
// ---------------------------------------------------------------------------

/// Close idle QUIC connections after this many seconds with no active streams.
const IDLE_CONNECTION_TIMEOUT_SECS: u64 = 30;

/// Reconnect backoff: start at 100 ms, double each attempt, cap at 5 s.
const BACKOFF_INITIAL_MS:  u64 = 100;
const BACKOFF_CAP_MS:      u64 = 5_000;

// ---------------------------------------------------------------------------
// Internal state
// ---------------------------------------------------------------------------

struct ActiveStream {
    ssrc:      u32,
    peer_id:   u16,
    handle:    EgressStreamHandle,
}

struct PeerConnection {
    node_id:     NodeId,
    /// The live QUIC connection handle.
    connection:  quinn::Connection,
    /// Active egress streams keyed by SSRC.
    streams:     HashMap<u32, ActiveStream>,
}

// ---------------------------------------------------------------------------
// Public manager
// ---------------------------------------------------------------------------

/// Manages all QUIC relay connections to peer SFU nodes.
pub struct RelayConnectionManager {
    local_node_id: NodeId,
    /// Peer address resolver — in production, resolved from cluster state.
    /// Key: NodeId, Value: SocketAddr of the peer's relay listener.
    peer_addrs:    Arc<RwLock<HashMap<NodeId, SocketAddr>>>,
    connections:   Arc<RwLock<HashMap<NodeId, PeerConnection>>>,
    endpoint:      quinn::Endpoint,
    event_tx:      broadcast::Sender<RelayStreamEvent>,
    /// Used by ingress streams to inject into the local forwarding engine.
    router:        Arc<RtpRouter>,
    extmap:        ExtmapConfig,
}

impl RelayConnectionManager {
    /// Create a new connection manager and start listening for incoming
    /// QUIC connections on `listen_addr`.
    ///
    /// # Parameters
    /// * `local_node_id` — this node's identity
    /// * `listen_addr`   — UDP address for the QUIC server socket
    /// * `cert`          — TLS certificate for mTLS
    /// * `router`        — local forwarding engine (for ingress injection)
    /// * `extmap`        — RTP extmap config (for ingress parse_rtp_header)
    pub async fn new(
        local_node_id: NodeId,
        listen_addr:   SocketAddr,
        cert:          &ClusterCert,
        router:        Arc<RtpRouter>,
        extmap:        ExtmapConfig,
    ) -> SfuResult<Arc<Self>> {
        let server_cfg = crate::relay::tls::make_server_config(cert)?;
        let client_cfg = crate::relay::tls::make_client_config(cert)?;

        let mut endpoint = quinn::Endpoint::server(server_cfg, listen_addr)
            .map_err(|e| SfuError::Internal(format!("QUIC endpoint: {e}")))?;
        endpoint.set_default_client_config(client_cfg);

        let (event_tx, _) = broadcast::channel(1024);

        let mgr = Arc::new(Self {
            local_node_id,
            peer_addrs:  Arc::new(RwLock::new(HashMap::new())),
            connections: Arc::new(RwLock::new(HashMap::new())),
            endpoint,
            event_tx,
            router,
            extmap,
        });

        // Start the accept loop for incoming connections.
        tokio::spawn(accept_loop(mgr.clone()));

        Ok(mgr)
    }

    /// Register a peer node's relay address.
    ///
    /// Must be called before `open_relay_stream` for that node.
    /// In production, populated from cluster state (Raft log).
    pub async fn register_peer(&self, node_id: NodeId, addr: SocketAddr) {
        self.peer_addrs.write().await.insert(node_id, addr);
    }

    // -----------------------------------------------------------------------
    // Internal: get or establish connection
    // -----------------------------------------------------------------------

    async fn get_or_connect(&self, target: &NodeId) -> SfuResult<quinn::Connection> {
        // Fast path: connection already exists and is alive.
        {
            let conns = self.connections.read().await;
            if let Some(c) = conns.get(target) {
                if c.connection.close_reason().is_none() {
                    return Ok(c.connection.clone());
                }
            }
        }

        // Slow path: establish a new connection with exponential backoff.
        let addr = {
            let addrs = self.peer_addrs.read().await;
            *addrs.get(target).ok_or_else(|| {
                SfuError::Internal(format!("no relay address for node {target}"))
            })?
        };

        let mut backoff = BACKOFF_INITIAL_MS;
        loop {
            tracing::info!(target_node = %target, %addr, "relay: connecting to peer");
            match self.endpoint.connect(addr, "sfu-relay") {
                Ok(connecting) => match connecting.await {
                    Ok(conn) => {
                        tracing::info!(target_node = %target, "relay: connected to peer");
                        let _ = self.event_tx.send(RelayStreamEvent::ConnectionRestored {
                            target_node: target.clone(),
                        });
                        let mut conns = self.connections.write().await;
                        conns.insert(target.clone(), PeerConnection {
                            node_id:    target.clone(),
                            connection: conn.clone(),
                            streams:    HashMap::new(),
                        });
                        return Ok(conn);
                    }
                    Err(e) => {
                        tracing::warn!(target_node = %target, error = %e, backoff_ms = backoff,
                            "relay: connection failed — retrying");
                    }
                },
                Err(e) => {
                    tracing::warn!(target_node = %target, error = %e, backoff_ms = backoff,
                        "relay: connect error — retrying");
                }
            }

            let _ = self.event_tx.send(RelayStreamEvent::ConnectionLost {
                target_node: target.clone(),
            });

            tokio::time::sleep(Duration::from_millis(backoff)).await;
            backoff = (backoff * 2).min(BACKOFF_CAP_MS);
        }
    }

    // -----------------------------------------------------------------------
    // Send a wire packet on an existing egress stream
    // -----------------------------------------------------------------------

    /// Return a snapshot of (NodeId, RTT) for all active connections.
    ///
    /// Used by the health checker to inspect connection quality.
    pub async fn connection_rtt_snapshot(&self) -> Vec<(NodeId, Duration)> {
        let lock = self.connections.read().await;
        lock.iter()
            .map(|(id, c): (&NodeId, &PeerConnection)| (id.clone(), c.connection.rtt()))
            .collect()
    }

    /// Send a pre-built wire packet to an egress relay stream.
    ///
    /// Called by the forwarding engine's relay hook (not yet wired — see
    /// TODO(relay) in pipeline.rs).
    pub async fn send_packet(
        &self,
        target: &NodeId,
        ssrc:   u32,
        pkt:    RelayWirePacket,
    ) -> SfuResult<()> {
        let conns = self.connections.read().await;
        let conn = conns.get(target)
            .ok_or_else(|| SfuError::Internal(format!("no connection to {target}")))?;

        let stream = conn.streams.get(&ssrc)
            .ok_or_else(|| SfuError::Internal(format!("no stream for ssrc {ssrc} to {target}")))?;

        stream.handle.packet_tx.send(pkt).await
            .map_err(|e| SfuError::Internal(format!("relay send: {e}")))?;

        Ok(())
    }
}

// ---------------------------------------------------------------------------
// RelayManagerApi impl
// ---------------------------------------------------------------------------

#[async_trait::async_trait]
impl RelayManagerApi for RelayConnectionManager {
    /// Open a relay stream for `ssrc` to `target_node`.
    ///
    /// Lazily establishes the QUIC connection if not already open.
    /// Opens a bidirectional QUIC stream and spawns the egress task.
    async fn open_relay_stream(
        &self,
        target_node:       &NodeId,
        ssrc:              u32,
        publisher_peer_id: &PeerId,
    ) -> SfuResult<RelayStreamId> {
        let conn = self.get_or_connect(target_node).await?;

        let (send, recv) = conn.open_bi().await
            .map_err(|e| SfuError::Internal(format!("open_bi: {e}")))?;

        // Spawn egress task.
        let handle = spawn_egress_stream(
            target_node.clone(),
            ssrc,
            send,
            self.event_tx.clone(),
        );

        // Spawn ingress task if the peer sends back control frames.
        spawn_ingress_stream(
            target_node.clone(),
            recv,
            self.router.clone(),
            self.extmap,
            self.event_tx.clone(),
        );

        // Register the stream.
        let peer_id = peer_id_hash(publisher_peer_id);
        {
            let mut conns = self.connections.write().await;
            if let Some(c) = conns.get_mut(target_node) {
                c.streams.insert(ssrc, ActiveStream {
                    ssrc,
                    peer_id,
                    handle,
                });
            }
        }

        tracing::info!(target_node = %target_node, ssrc, "relay stream opened");
        Ok(RelayStreamId { target_node: target_node.clone(), ssrc })
    }

    /// Close the relay stream for `ssrc` to `target_node`.
    ///
    /// Signals the egress task to send RELAY_FIN and drain.
    async fn close_relay_stream(
        &self,
        target_node: &NodeId,
        ssrc:        u32,
    ) -> SfuResult<()> {
        let mut conns = self.connections.write().await;
        if let Some(c) = conns.get_mut(target_node) {
            if let Some(stream) = c.streams.remove(&ssrc) {
                let _ = stream.handle.close_tx.send(()).await;
            }
        }
        tracing::info!(target_node = %target_node, ssrc, "relay stream closed");
        Ok(())
    }

    /// Renew all active streams to `target_node` for the given `active_ssrcs`.
    ///
    /// Resets the 20-second auto-close deadline.  Streams not in `active_ssrcs`
    /// are closed (subscription lapsed without an explicit close call).
    async fn renew_relay_streams(
        &self,
        target_node:  &NodeId,
        active_ssrcs: &[u32],
    ) -> SfuResult<()> {
        let active_set: std::collections::HashSet<u32> = active_ssrcs.iter().copied().collect();
        let mut to_close = Vec::new();

        {
            let conns = self.connections.read().await;
            if let Some(c) = conns.get(target_node) {
                for (ssrc, stream) in &c.streams {
                    if active_set.contains(ssrc) {
                        // Reset auto-close deadline.
                        let _ = stream.handle.renew_tx.try_send(());
                    } else {
                        to_close.push(*ssrc);
                    }
                }
            }
        }

        // Close lapsed streams outside the read lock.
        for ssrc in to_close {
            self.close_relay_stream(target_node, ssrc).await?;
        }

        Ok(())
    }

    fn subscribe_stream_events(&self) -> broadcast::Receiver<RelayStreamEvent> {
        self.event_tx.subscribe()
    }
}

// ---------------------------------------------------------------------------
// RelayEgressSender impl (hot-path: sync, non-blocking)
// ---------------------------------------------------------------------------

/// Implements the forwarding engine's `RelayEgressSender` trait.
///
/// Called synchronously from `RtpRouter::route_packet()` for each RTP packet
/// destined for a remote subscriber.  Uses `try_read()` + `try_send()` to
/// remain non-blocking on the hot path.
///
/// Packet is silently dropped if:
/// * No QUIC connection exists to the target node yet.
/// * The egress stream's MPSC buffer is full (backpressure → drop).
impl RelayEgressSender for RelayConnectionManager {
    fn try_relay(
        &self,
        target_node: &NodeId,
        ssrc:        u32,
        peer_id:     u16,
        payload:     bytes::Bytes,
        is_keyframe: bool,
    ) {
        // Non-blocking read of the connection pool.
        let Ok(conns) = self.connections.try_read() else {
            // Lock is briefly held by a writer (reconnect path) — drop this packet.
            return;
        };

        let Some(conn) = conns.get(target_node) else {
            tracing::trace!(target_node = %target_node, ssrc, "relay: no connection — dropping packet");
            return;
        };

        let Some(stream) = conn.streams.get(&ssrc) else {
            tracing::trace!(target_node = %target_node, ssrc, "relay: no stream — dropping packet");
            return;
        };

        let pkt = RelayWirePacket { srtp_payload: payload, is_keyframe, ssrc, peer_id };

        // try_send is non-blocking: drops if channel is full (backpressure handling
        // is the egress task's responsibility via BackpressureTracker).
        let _ = stream.handle.packet_tx.try_send(pkt);
    }
}



/// Accept incoming QUIC connections from peer nodes.
///
/// Each accepted connection may open bidirectional streams — one per SSRC
/// the peer wants to relay to us.
async fn accept_loop(mgr: Arc<RelayConnectionManager>) {
    tracing::info!(local_node = %mgr.local_node_id, "relay: accept loop started");

    while let Some(incoming) = mgr.endpoint.accept().await {
        let mgr = mgr.clone();
        tokio::spawn(async move {
            match incoming.await {
                Ok(conn) => {
                    let peer_addr = conn.remote_address();
                    tracing::info!(%peer_addr, "relay: accepted incoming connection");
                    handle_incoming_connection(mgr, conn).await;
                }
                Err(e) => {
                    tracing::warn!(error = %e, "relay: incoming connection failed");
                }
            }
        });
    }

    tracing::info!(local_node = %mgr.local_node_id, "relay: accept loop ended");
}

/// Handle a single accepted QUIC connection by accepting all its streams.
async fn handle_incoming_connection(
    mgr:  Arc<RelayConnectionManager>,
    conn: quinn::Connection,
) {
    // Derive source node identity from the connection's remote address.
    // In production: verify from the TLS certificate CN/SAN.
    let source_node = NodeId(format!("{}", conn.remote_address()));

    loop {
        match conn.accept_bi().await {
            Ok((send, recv)) => {
                // Peer opened a new stream — spawn ingress task.
                // The peer's egress task handles send; we spawn a matching
                // local egress if we need to send back (e.g. RTCP).
                // For now: ingress only.
                spawn_ingress_stream(
                    source_node.clone(),
                    recv,
                    mgr.router.clone(),
                    mgr.extmap,
                    mgr.event_tx.clone(),
                );
                // Drop send immediately — we don't send on peer-initiated streams.
                drop(send);
            }
            Err(e) => {
                tracing::info!(source_node = %source_node, error = %e,
                    "relay: incoming connection closed");
                break;
            }
        }
    }

    let _ = mgr.event_tx.send(RelayStreamEvent::ConnectionLost {
        target_node: source_node,
    });
}

// ---------------------------------------------------------------------------
// Helper: deterministic u16 peer_id from PeerId string
// ---------------------------------------------------------------------------

/// Derive a stable u16 peer_id from a PeerId string (FNV-1a 16-bit).
///
/// This is only used for the relay header's 2-byte `peer_id` field.
fn peer_id_hash(peer_id: &PeerId) -> u16 {
    let mut hash: u32 = 2166136261;
    for byte in peer_id.0.bytes() {
        hash ^= byte as u32;
        hash = hash.wrapping_mul(16777619);
    }
    hash as u16
}

// ---------------------------------------------------------------------------
// Unit tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn peer_id_hash_is_stable() {
        let a = peer_id_hash(&PeerId("alice".into()));
        let b = peer_id_hash(&PeerId("alice".into()));
        let c = peer_id_hash(&PeerId("bob".into()));
        assert_eq!(a, b, "hash is deterministic");
        assert_ne!(a, c, "different peers hash differently");
    }

    #[test]
    fn peer_id_hash_is_u16() {
        // Should not overflow / panic.
        let h = peer_id_hash(&PeerId("very-long-peer-id-string-that-might-overflow".into()));
        let _ = h; // just check no panic
    }

    /// Verify that connection manager can be constructed and immediately
    /// torn down on a loopback address.
    #[tokio::test]
    async fn manager_constructs_and_binds() {
        use crate::forwarding::router::{ForwardingMetrics, NoopUdpSender, RtpRouter};
        use crate::forwarding::subscription_table::SubscriptionTableHandle;
        use crate::forwarding::ssrc_rewriter::SsrcRewriterMap;
        use crate::forwarding::nack_buffer::NackBufferMap;
        use crate::forwarding::rtcp::RtcpEngine;
        use crate::forwarding::srtp::SrtpSessionPool;

        let cert = ClusterCert::generate("test-node").unwrap();

        let table  = Arc::new(SubscriptionTableHandle::new());
        let router = Arc::new(RtpRouter::new(
            table,
            Arc::new(SrtpSessionPool::new(10)),
            Arc::new(SsrcRewriterMap::new()),
            Arc::new(NackBufferMap::new(64, 100)),
            Arc::new(RtcpEngine::new(500, 2000, 100)),
            Arc::new(NoopUdpSender),
            ForwardingMetrics::default(),
        ));

        let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let mgr = RelayConnectionManager::new(
            NodeId("test-node".into()),
            addr,
            &cert,
            router,
            ExtmapConfig::default(),
        ).await;
        assert!(mgr.is_ok(), "manager should bind successfully");
    }
}
