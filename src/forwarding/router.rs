//! RTP Router — core of the forwarding hot path.
//!
//! For each incoming RTP packet, the router:
//! 1. Loads the current SubscriptionTable snapshot (atomic, zero-cost)
//! 2. Looks up SSRC → `Vec<EgressEntry>`
//! 3. For each active entry: gate → rewrite → encrypt → send
//!
//! See `docs/data-plane/forwarding.md § RTP Router`.

use crate::forwarding::subscription_table::SubscriptionTableHandle;
use crate::forwarding::srtp::SrtpSessionPool;
use crate::forwarding::ssrc_rewriter::SsrcRewriterMap;
use crate::forwarding::simulcast_gate;
use crate::forwarding::nack_buffer::NackBufferMap;
use crate::forwarding::rtcp::RtcpEngine;
use std::sync::Arc;

/// Parsed RTP packet (after SRTP decryption on ingress).
pub struct RtpPacket {
    /// Synchronization source identifier (publisher's SSRC).
    pub ssrc:           u32,
    /// RTP sequence number.
    pub sequence:       u16,
    /// RTP timestamp.
    pub timestamp:      u32,
    /// Decrypted RTP payload.
    pub payload:        bytes::Bytes,
    /// Simulcast spatial layer index (0–2).
    pub spatial_layer:  u8,
    /// Simulcast temporal layer index (0–2).
    pub temporal_layer: u8,
    // TODO: TWCC transport-wide sequence number
    // TODO: RTP header extensions (RID, MID, etc.)
}

/// Result of routing a single RTP packet.
pub struct RouteResult {
    /// Number of subscribers that received this packet.
    pub forwarded: u32,
    /// Number of subscribers skipped (paused, layer-gated, etc.).
    pub dropped:   u32,
}

/// The RTP Router — executes the forwarding hot path.
///
/// # Performance Invariants
///
/// - `route_packet` MUST NOT block, heap-allocate, or acquire mutex locks.
/// - The only syscalls allowed are `sendmsg` for UDP output.
/// - Target: < 10 µs per packet on modern hardware.
pub struct RtpRouter {
    table_handle:   Arc<SubscriptionTableHandle>,
    srtp_pool:      Arc<SrtpSessionPool>,
    ssrc_rewriters: Arc<SsrcRewriterMap>,
    nack_buffers:   Arc<NackBufferMap>,
    rtcp_engine:    Arc<RtcpEngine>,
}

impl RtpRouter {
    pub fn new(
        table_handle:   Arc<SubscriptionTableHandle>,
        srtp_pool:      Arc<SrtpSessionPool>,
        ssrc_rewriters: Arc<SsrcRewriterMap>,
        nack_buffers:   Arc<NackBufferMap>,
        rtcp_engine:    Arc<RtcpEngine>,
    ) -> Self {
        Self { table_handle, srtp_pool, ssrc_rewriters, nack_buffers, rtcp_engine }
    }

    /// Route a single decrypted RTP packet to all matching subscribers.
    ///
    /// # Hot Path — called for every incoming RTP packet.
    pub async fn route_packet(&self, packet: &RtpPacket) -> RouteResult {
        // 1. Atomic load — current SubscriptionTable snapshot.
        let table = self.table_handle.load();

        // 2. Store in NACK ring buffer for potential retransmission.
        // TODO: self.nack_buffers.store(packet.ssrc, packet.sequence, &packet.payload);

        // 3. Record TWCC arrival timestamp for congestion feedback.
        // TODO: self.rtcp_engine.record_twcc_arrival(packet);

        // 4. Look up egress entries for this publisher SSRC.
        let egress_entries = table.lookup(packet.ssrc);

        let mut forwarded = 0u32;
        let mut dropped = 0u32;

        for entry in egress_entries {
            // 4a. Skip soft-paused subscriptions.
            if !entry.active {
                dropped += 1;
                continue;
            }

            // 4b. Simulcast layer gate — drop if packet exceeds subscriber's config.
            if !simulcast_gate::should_forward(packet, &entry.simulcast_config) {
                dropped += 1;
                continue;
            }

            // 4c. SSRC rewrite + sequence number adjustment.
            // TODO: let rewritten = self.ssrc_rewriters.rewrite(packet, entry);

            // 4d. SRTP re-encrypt with subscriber's SRTP context.
            // TODO: let encrypted = self.srtp_pool.encrypt(entry.transport_key, &rewritten);

            // 4e. UDP send to subscriber.
            // TODO: udp_send(entry.transport_key, &encrypted).await;

            forwarded += 1;
        }

        // TODO: Increment metrics: sfu_packets_forwarded_total, sfu_packets_dropped_total

        RouteResult { forwarded, dropped }
    }
}

// TODO: Implement batch processing (process N packets before yielding to runtime)
// TODO: Implement per-core routing (pin forwarding task to CPU core via core_affinity)
