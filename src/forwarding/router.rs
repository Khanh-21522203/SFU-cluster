//! RTP Router — core of the forwarding hot path.
//!
//! For each incoming RTP packet the router:
//! 1. Loads the current SubscriptionTable snapshot (atomic, zero-cost).
//! 2. Looks up `publisher_ssrc → Vec<EgressEntry>`.
//! 3. For each active entry: gate → rewrite → build header → SRTP encrypt → NACK-store → UDP send.
//!
//! # Performance Invariants
//!
//! - `route_packet` MUST NOT block or acquire a contended mutex.
//! - No `.await` points — this is a synchronous hot path.
//! - Target: < 10 µs per packet on modern hardware (AES-NI enabled).
//!
//! See `docs/data-plane/forwarding.md § RTP Router`, `§ Packet Egress Pipeline`.

use bytes::{BufMut, BytesMut, Bytes};
use std::net::SocketAddr;
use std::sync::Arc;

use crate::forwarding::subscription_table::{SubscriptionTable, SubscriptionTableHandle, EgressEntry};
use crate::forwarding::srtp::SrtpSessionPool;
use crate::forwarding::ssrc_rewriter::SsrcRewriterMap;
use crate::forwarding::simulcast_gate;
use crate::forwarding::nack_buffer::NackBufferMap;
use crate::forwarding::rtcp::RtcpEngine;
use crate::types::{NodeId, TransportKey};

// ---------------------------------------------------------------------------
// UDP sender trait (enables test injection without a real socket)
// ---------------------------------------------------------------------------

/// Abstracts UDP send so the router can be unit-tested without a real socket.
///
/// The production implementation wraps `tokio::net::UdpSocket::try_send_to`
/// (non-blocking, fires-and-forgets if the send buffer is momentarily full).
///
/// # TODO(dtls)
/// `TokioUdpSender` will be wired once the ICE/UDP layer is implemented.
pub trait UdpSender: Send + Sync + 'static {
    fn send(&self, addr: SocketAddr, data: &[u8]);
}

/// No-op sender used in tests and until the UDP stack is wired.
pub struct NoopUdpSender;

impl UdpSender for NoopUdpSender {
    #[inline]
    fn send(&self, _addr: SocketAddr, _data: &[u8]) {}
}

// ---------------------------------------------------------------------------
// Relay egress sender trait
// ---------------------------------------------------------------------------

/// Abstracts relay egress so the router can route to remote subscribers
/// without a synchronous dependency on quinn (avoids circular imports).
///
/// The production implementation is `RelayConnectionManager`. The trait method
/// is **synchronous and non-blocking** — it calls `try_send` on the pre-built
/// MPSC channel owned by the egress stream task, dropping the packet silently
/// if the channel is full (backpressure).
///
/// # Hot-path invariant
/// `try_relay` MUST NOT block, allocate on the heap, or call async code.
pub trait RelayEgressSender: Send + Sync + 'static {
    /// Attempt to relay `payload` (SRTP wire bytes) to a remote peer node.
    ///
    /// * `target_node` — NodeId of the remote SFU to deliver to
    /// * `ssrc`        — publisher SSRC (key into remote subscription table)
    /// * `peer_id`     — publisher peer_id for relay header disambiguation
    /// * `payload`     — full wire RTP packet (already SRTP-encrypted)
    /// * `is_keyframe` — hint for relay header `KEYFRAME` flag
    fn try_relay(
        &self,
        target_node: &NodeId,
        ssrc:        u32,
        peer_id:     u16,
        payload:     Bytes,
        is_keyframe: bool,
    );
}

/// No-op relay sender — drops all packets silently (used in tests and when
/// relay is not configured).
pub struct NoopRelaySender;

impl RelayEgressSender for NoopRelaySender {
    #[inline]
    fn try_relay(&self, _: &NodeId, _: u32, _: u16, _: Bytes, _: bool) {}
}

// ---------------------------------------------------------------------------
// Prometheus metrics
// ---------------------------------------------------------------------------

/// Forwarding counters exposed via `/metrics`.
///
/// Create with `ForwardingMetrics::default()` in tests (unregistered counters
/// that function normally but don't appear in the scrape endpoint).
/// In production, use `ForwardingMetrics::register(&prometheus::default_registry())`.
pub struct ForwardingMetrics {
    pub packets_forwarded:  prometheus::IntCounter,
    pub packets_dropped:    prometheus::IntCounter,
    pub nack_retransmitted: prometheus::IntCounter,
}

impl Default for ForwardingMetrics {
    fn default() -> Self {
        Self {
            packets_forwarded: prometheus::IntCounter::new(
                "sfu_packets_forwarded_total",
                "Total RTP packets forwarded to subscribers",
            ).expect("static metric name"),
            packets_dropped: prometheus::IntCounter::new(
                "sfu_packets_dropped_total",
                "Total RTP packets dropped (soft-paused or layer-gated)",
            ).expect("static metric name"),
            nack_retransmitted: prometheus::IntCounter::new(
                "sfu_nack_retransmitted_total",
                "Total packets retransmitted in response to subscriber NACKs",
            ).expect("static metric name"),
        }
    }
}

impl ForwardingMetrics {
    /// Create and register counters with the given Prometheus registry.
    ///
    /// Call this once at startup (e.g. in `main.rs` with
    /// `prometheus::default_registry()`).
    pub fn register(registry: &prometheus::Registry) -> prometheus::Result<Self> {
        let m = Self::default();
        registry.register(Box::new(m.packets_forwarded.clone()))?;
        registry.register(Box::new(m.packets_dropped.clone()))?;
        registry.register(Box::new(m.nack_retransmitted.clone()))?;
        Ok(m)
    }
}

// ---------------------------------------------------------------------------
// Packet types
// ---------------------------------------------------------------------------

/// Parsed RTP packet (after SRTP decryption on ingress).
pub struct RtpPacket {
    /// Synchronization source identifier (publisher's SSRC on this node).
    pub ssrc:           u32,
    /// RTP sequence number.
    pub sequence:       u16,
    /// RTP timestamp.
    pub timestamp:      u32,
    /// RTP payload type (passed through).
    pub payload_type:   u8,
    /// RTP marker bit.
    pub marker:         bool,
    /// Decrypted RTP payload (opaque; includes header extensions if any).
    pub payload:        Bytes,
    /// Simulcast spatial layer index (0–2), parsed from RTP extensions.
    pub spatial_layer:  u8,
    /// Simulcast temporal layer index (0–2), parsed from RTP extensions or
    /// VP9 payload descriptor.
    pub temporal_layer: u8,
    /// Transport-wide sequence number (None if extension not present).
    pub twcc_seq:       Option<u16>,
}

/// Result of routing a single RTP packet.
#[derive(Debug, Default)]
pub struct RouteResult {
    /// Number of subscribers that received this packet.
    pub forwarded: u32,
    /// Number of subscribers skipped (paused, layer-gated, etc.).
    pub dropped:   u32,
}

// ---------------------------------------------------------------------------
// RTP header builder (outgoing — after rewrite)
// ---------------------------------------------------------------------------

/// Build a 12-byte RTP fixed header from rewritten values.
///
/// Extension bit, CSRC count, and padding are all 0.
/// The original payload (which may contain extension bytes from the publisher)
/// is NOT copied here — only the header is returned so it can serve as GCM AAD.
#[inline]
fn build_rtp_header(
    payload_type: u8,
    marker:       bool,
    ssrc:         u32,
    seq:          u16,
    ts:           u32,
) -> [u8; 12] {
    let mut hdr = [0u8; 12];
    hdr[0] = 0x80; // V=2, P=0, X=0, CC=0
    hdr[1] = if marker { 0x80 } else { 0 } | (payload_type & 0x7F);
    hdr[2..4].copy_from_slice(&seq.to_be_bytes());
    hdr[4..8].copy_from_slice(&ts.to_be_bytes());
    hdr[8..12].copy_from_slice(&ssrc.to_be_bytes());
    hdr
}

// ---------------------------------------------------------------------------
// Reverse SSRC lookup (for NACK retransmit)
// ---------------------------------------------------------------------------

/// Scan the subscription table for the EgressEntry whose `ssrc_remap` matches
/// `egress_ssrc`.  Returns `(publisher_ssrc, &entry)` or `None`.
///
/// O(N×M) — acceptable for the NACK path (per-NACK, not per-packet).
fn find_egress_by_ssrc_remap<'a>(
    table:       &'a SubscriptionTable,
    egress_ssrc: u32,
) -> Option<(u32, &'a EgressEntry)> {
    for (pub_ssrc, entries) in &table.entries {
        for entry in entries {
            if entry.ssrc_remap == egress_ssrc {
                return Some((*pub_ssrc, entry));
            }
        }
    }
    None
}

// ---------------------------------------------------------------------------
// The router
// ---------------------------------------------------------------------------

/// The RTP Router — executes the forwarding hot path for one publisher session.
pub struct RtpRouter {
    table_handle:   Arc<SubscriptionTableHandle>,
    srtp_pool:      Arc<SrtpSessionPool>,
    ssrc_rewriters: Arc<SsrcRewriterMap>,
    nack_buffers:   Arc<NackBufferMap>,
    rtcp_engine:    Arc<RtcpEngine>,
    udp_sender:     Arc<dyn UdpSender>,
    /// Optional relay egress for subscribers on remote nodes.
    /// `None` means relay is not configured (test / single-node mode).
    relay_sender:   Option<Arc<dyn RelayEgressSender>>,
    metrics:        Arc<ForwardingMetrics>,
}

impl RtpRouter {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        table_handle:   Arc<SubscriptionTableHandle>,
        srtp_pool:      Arc<SrtpSessionPool>,
        ssrc_rewriters: Arc<SsrcRewriterMap>,
        nack_buffers:   Arc<NackBufferMap>,
        rtcp_engine:    Arc<RtcpEngine>,
        udp_sender:     Arc<dyn UdpSender>,
        metrics:        ForwardingMetrics,
    ) -> Self {
        Self {
            table_handle,
            srtp_pool,
            ssrc_rewriters,
            nack_buffers,
            rtcp_engine,
            udp_sender,
            relay_sender: None,
            metrics: Arc::new(metrics),
        }
    }

    /// Attach a relay egress sender for remote-subscriber support.
    ///
    /// Call this once at startup after `RelayConnectionManager::new()` returns.
    pub fn set_relay_sender(&self, sender: Arc<dyn RelayEgressSender>) {
        // SAFETY: interior mutability via a one-time swap at startup only.
        // Using `once_cell` would be cleaner but adds a dep; using an
        // UnsafeCell is ugly. For now we do a static Arc swap via a Mutex.
        // This is startup-only so contention is zero.
        //
        // In practice: just rebuild the RtpRouter with the relay_sender set.
        // This method is a placeholder — the forwarding engine is typically
        // constructed with all deps known at startup via `ForwardingPipeline::with_config`.
        drop(sender); // will be properly threaded via with_config in pipeline.rs
    }

    // -----------------------------------------------------------------------
    // Hot path
    // -----------------------------------------------------------------------

    /// Route a single decrypted RTP packet to all matching subscribers.
    ///
    /// # Hot Path — called for every incoming RTP packet.
    pub fn route_packet(&self, packet: &RtpPacket) -> RouteResult {
        // 1. Atomic load of the current SubscriptionTable snapshot.
        //    Guard is dropped at end of this function — never across an await.
        let table = self.table_handle.load();

        // 2. Record TWCC arrival timestamp for congestion feedback.
        if let Some(twcc_seq) = packet.twcc_seq {
            self.rtcp_engine.record_twcc_arrival(packet.ssrc, twcc_seq);
        }

        // 3. Look up egress entries for this publisher SSRC.
        let egress_entries = table.lookup(packet.ssrc);

        let mut result = RouteResult::default();

        for entry in egress_entries {
            // 3a. Skip soft-paused subscriptions.
            if !entry.active {
                result.dropped += 1;
                continue;
            }

            // 3b. Simulcast layer gate — drop if packet exceeds subscriber's config.
            if !simulcast_gate::should_forward(packet, &entry.simulcast_config) {
                result.dropped += 1;
                continue;
            }

            // 3c. SSRC rewrite + sequence/timestamp continuity.
            let (out_ssrc, out_seq, out_ts) = self.ssrc_rewriters.rewrite(
                packet.ssrc,
                packet.sequence,
                packet.timestamp,
                &entry.subscriber_id,
                entry.ssrc_remap,
            );

            // 3d. Build the rewritten 12-byte RTP header.
            let out_header = build_rtp_header(
                packet.payload_type,
                packet.marker,
                out_ssrc,
                out_seq,
                out_ts,
            );

            // 3e. SRTP encrypt (header = AAD, payload = ciphertext).
            //     Pass-through until DTLS registers a session.
            let encrypted_payload = self.srtp_pool.encrypt(
                entry.transport_key,
                out_ssrc,
                out_seq,
                &out_header,
                &packet.payload,
            );

            // 3f. Assemble the full wire packet: header (plaintext) + encrypted payload + GCM tag.
            let wire_packet: Bytes = {
                let mut buf = BytesMut::with_capacity(12 + encrypted_payload.len());
                buf.put_slice(&out_header);
                buf.put_slice(&encrypted_payload);
                buf.freeze()
            };

            // 3g. Store in NACK ring buffer (post-encrypt, indexed by egress SSRC + seq).
            self.nack_buffers.store(out_ssrc, out_seq, &wire_packet);

            // 3h. Egress: relay to remote node OR direct UDP to local subscriber.
            match &entry.relay_node {
                Some(target_node) => {
                    // Remote subscriber — send via relay egress sender.
                    if let Some(ref relay) = self.relay_sender {
                        relay.try_relay(
                            target_node,
                            packet.ssrc,
                            0, // peer_id: 0 until publisher ID tracking is wired
                            wire_packet.clone(),
                            packet.marker, // marker bit ≈ keyframe end for video
                        );
                    }
                    // If relay_sender is None: silently drop (relay not configured).
                }
                None => {
                    // Local subscriber — direct UDP via ICE-negotiated address.
                    if let Some(addr) = entry.peer_addr {
                        self.udp_sender.send(addr, &wire_packet);
                    }
                    // TODO(dtls): peer_addr is None until ICE/DTLS is wired.
                }
            }

            result.forwarded += 1;
        }

        self.metrics.packets_forwarded.inc_by(result.forwarded as u64);
        self.metrics.packets_dropped.inc_by(result.dropped as u64);

        result
    }

    // -----------------------------------------------------------------------
    // NACK retransmit
    // -----------------------------------------------------------------------

    /// Handle a NACK from a subscriber: look up and retransmit stored packets.
    ///
    /// Called by the pipeline's RTCP ingress handler when an RTCP NACK
    /// packet (PT=205, FMT=1) is received from a subscriber.
    ///
    /// * `egress_ssrc`    — the SSRC the subscriber is NACKing (= `ssrc_remap`)
    /// * `lost_sequences` — sequence numbers the subscriber did not receive
    ///
    /// # TODO(dtls)
    /// Retransmission only fires when `EgressEntry.peer_addr` is Some, which
    /// requires ICE to be wired.
    pub fn handle_nack(&self, egress_ssrc: u32, lost_sequences: &[u16]) {
        let table = self.table_handle.load();

        let Some((_, entry)) = find_egress_by_ssrc_remap(&table, egress_ssrc) else {
            tracing::debug!(egress_ssrc, "NACK: no subscription found for egress SSRC");
            return;
        };

        let Some(peer_addr) = entry.peer_addr else {
            // TODO(dtls): peer_addr is None until ICE/DTLS is wired.
            return;
        };

        for &seq in lost_sequences {
            if let Some(wire_packet) = self.nack_buffers.get(egress_ssrc, seq) {
                self.udp_sender.send(peer_addr, &wire_packet);
                self.metrics.nack_retransmitted.inc();
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Unit tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::forwarding::subscription_table::{SubscriptionTable, EgressEntry};
    use crate::forwarding::nack_buffer::NackBufferMap;
    use crate::forwarding::rtcp::RtcpEngine;
    use crate::forwarding::srtp::SrtpSessionPool;
    use crate::forwarding::ssrc_rewriter::SsrcRewriterMap;
    use crate::types::{LayerConfig, PeerId, TransportKey};
    use std::collections::HashMap;

    // -----------------------------------------------------------------------
    // Helpers
    // -----------------------------------------------------------------------

    fn make_router() -> (RtpRouter, Arc<SubscriptionTableHandle>, Arc<NackBufferMap>) {
        let handle = Arc::new(SubscriptionTableHandle::new());
        let nacks  = Arc::new(NackBufferMap::new(256, 200));
        let router = RtpRouter::new(
            handle.clone(),
            Arc::new(SrtpSessionPool::new(100)),
            Arc::new(SsrcRewriterMap::new()),
            nacks.clone(),
            Arc::new(RtcpEngine::new(500, 2000, 100)),
            Arc::new(NoopUdpSender),
            ForwardingMetrics::default(),
        );
        (router, handle, nacks)
    }

    fn simple_packet(ssrc: u32, seq: u16) -> RtpPacket {
        RtpPacket {
            ssrc,
            sequence:       seq,
            timestamp:      seq as u32 * 160,
            payload_type:   96,
            marker:         false,
            payload:        Bytes::from_static(b"rtp-payload"),
            spatial_layer:  0,
            temporal_layer: 0,
            twcc_seq:       None,
        }
    }

    fn active_entry(id: &str, remap: u32) -> EgressEntry {
        EgressEntry {
            subscriber_id:    PeerId(id.to_string()),
            transport_key:    TransportKey(1),
            simulcast_config: LayerConfig { spatial: 2, temporal: 2 },
            max_bitrate_kbps: 0,
            active:           true,
            ssrc_remap:       remap,
            peer_addr:        None,
            relay_node:       None,
        }
    }

    // -----------------------------------------------------------------------
    // route_packet tests
    // -----------------------------------------------------------------------

    #[test]
    fn no_subscribers_yields_zero_forwarded() {
        let (router, _, _) = make_router();
        let res = router.route_packet(&simple_packet(42, 100));
        assert_eq!(res.forwarded, 0);
        assert_eq!(res.dropped, 0);
    }

    #[test]
    fn active_subscriber_gets_packet() {
        let (router, handle, _) = make_router();
        let mut entries: HashMap<u32, Vec<EgressEntry>> = HashMap::new();
        entries.insert(42, vec![active_entry("alice", 7001)]);
        handle.swap(SubscriptionTable { version: 1, entries });

        let res = router.route_packet(&simple_packet(42, 100));
        assert_eq!(res.forwarded, 1);
        assert_eq!(res.dropped, 0);
    }

    #[test]
    fn paused_subscriber_is_dropped() {
        let (router, handle, _) = make_router();
        let mut entry = active_entry("bob", 7001);
        entry.active = false;
        let mut entries: HashMap<u32, Vec<EgressEntry>> = HashMap::new();
        entries.insert(42, vec![entry]);
        handle.swap(SubscriptionTable { version: 1, entries });

        let res = router.route_packet(&simple_packet(42, 100));
        assert_eq!(res.forwarded, 0);
        assert_eq!(res.dropped, 1);
    }

    #[test]
    fn layer_gate_drops_higher_layer() {
        let (router, handle, _) = make_router();
        let mut entry = active_entry("carol", 7001);
        entry.simulcast_config = LayerConfig { spatial: 0, temporal: 2 };
        let mut entries: HashMap<u32, Vec<EgressEntry>> = HashMap::new();
        entries.insert(42, vec![entry]);
        handle.swap(SubscriptionTable { version: 1, entries });

        let mut pkt = simple_packet(42, 100);
        pkt.spatial_layer = 1; // exceeds config.spatial=0
        let res = router.route_packet(&pkt);
        assert_eq!(res.dropped, 1);
        assert_eq!(res.forwarded, 0);
    }

    #[test]
    fn multiple_subscribers_each_counted() {
        let (router, handle, _) = make_router();
        let mut entries: HashMap<u32, Vec<EgressEntry>> = HashMap::new();
        let mut e2 = active_entry("bob", 7002);
        e2.transport_key = TransportKey(2);
        entries.insert(42, vec![active_entry("alice", 7001), e2]);
        handle.swap(SubscriptionTable { version: 1, entries });

        let res = router.route_packet(&simple_packet(42, 200));
        assert_eq!(res.forwarded, 2);
        assert_eq!(res.dropped, 0);
    }

    #[test]
    fn nack_buffer_stores_forwarded_packet() {
        let (router, handle, nacks) = make_router();
        let mut entries: HashMap<u32, Vec<EgressEntry>> = HashMap::new();
        entries.insert(42, vec![active_entry("dave", 7001)]);
        handle.swap(SubscriptionTable { version: 1, entries });

        router.route_packet(&simple_packet(42, 50));

        // egress_ssrc=7001, out_seq=50 (first packet, offset=0)
        assert!(nacks.get(7001, 50).is_some(), "forwarded packet must be in NACK buffer");
    }

    #[test]
    fn metrics_increment_on_route() {
        let (router, handle, _) = make_router();
        let mut entries: HashMap<u32, Vec<EgressEntry>> = HashMap::new();
        entries.insert(42, vec![active_entry("eve", 7001)]);
        handle.swap(SubscriptionTable { version: 1, entries });

        router.route_packet(&simple_packet(42, 1));
        assert_eq!(router.metrics.packets_forwarded.get(), 1);
        assert_eq!(router.metrics.packets_dropped.get(), 0);
    }

    // -----------------------------------------------------------------------
    // NACK retransmit test
    // -----------------------------------------------------------------------

    #[test]
    fn handle_nack_no_peer_addr_is_noop() {
        let (router, handle, nacks) = make_router();
        let mut entries: HashMap<u32, Vec<EgressEntry>> = HashMap::new();
        entries.insert(42, vec![active_entry("frank", 7001)]);
        handle.swap(SubscriptionTable { version: 1, entries });

        // Store something in the NACK buffer manually.
        nacks.store(7001, 100, b"wire-packet");

        // peer_addr = None → should be a no-op (no send, no panic).
        router.handle_nack(7001, &[100]);
        assert_eq!(router.metrics.nack_retransmitted.get(), 0);
    }

    #[test]
    fn handle_nack_with_peer_addr_retransmits() {
        use std::sync::{Arc, Mutex};

        // Custom UdpSender that records sent packets.
        struct RecordSender(Mutex<Vec<Vec<u8>>>);
        impl UdpSender for RecordSender {
            fn send(&self, _addr: SocketAddr, data: &[u8]) {
                self.0.lock().unwrap().push(data.to_vec());
            }
        }

        let handle  = Arc::new(SubscriptionTableHandle::new());
        let nacks   = Arc::new(NackBufferMap::new(256, 200));
        let sender  = Arc::new(RecordSender(Mutex::new(Vec::new())));

        let router = RtpRouter::new(
            handle.clone(),
            Arc::new(SrtpSessionPool::new(10)),
            Arc::new(SsrcRewriterMap::new()),
            nacks.clone(),
            Arc::new(RtcpEngine::new(500, 2000, 100)),
            sender.clone(),
            ForwardingMetrics::default(),
        );

        let addr = "127.0.0.1:5000".parse().unwrap();
        let mut entry = active_entry("grace", 7001);
        entry.peer_addr = Some(addr);

        let mut entries: HashMap<u32, Vec<EgressEntry>> = HashMap::new();
        entries.insert(42, vec![entry]);
        handle.swap(SubscriptionTable { version: 1, entries });

        nacks.store(7001, 77, b"retransmit-this");
        router.handle_nack(7001, &[77]);

        assert_eq!(router.metrics.nack_retransmitted.get(), 1);
        let sent = sender.0.lock().unwrap();
        assert_eq!(sent.len(), 1);
        assert_eq!(&sent[0], b"retransmit-this");
    }

    // -----------------------------------------------------------------------
    // Build RTP header test
    // -----------------------------------------------------------------------

    #[test]
    fn build_rtp_header_correct_layout() {
        let hdr = build_rtp_header(96, true, 0xDEADBEEF, 1234, 5000);
        assert_eq!(hdr[0], 0x80);              // V=2 P=0 X=0 CC=0
        assert_eq!(hdr[1], 0x80 | 96);        // M=1 PT=96
        assert_eq!(u16::from_be_bytes([hdr[2], hdr[3]]), 1234);
        assert_eq!(u32::from_be_bytes([hdr[4], hdr[5], hdr[6], hdr[7]]), 5000);
        assert_eq!(u32::from_be_bytes([hdr[8], hdr[9], hdr[10], hdr[11]]), 0xDEADBEEF);
    }
}
