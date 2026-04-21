//! Per-SSRC relay stream tasks.
//!
//! Each active relay stream is a pair of tokio tasks:
//!
//! * **`EgressRelayStream`** (publisher's node → peer): reads wire RTP packets
//!   from an `mpsc` channel fed by the local forwarding engine, prepends the
//!   12-byte relay header, and writes them into a QUIC `SendStream`.
//!
//! * **`IngressRelayStream`** (peer → subscriber's node): reads relay frames
//!   from a QUIC `RecvStream`, decodes the header, and injects the SRTP
//!   payload directly into the local `RtpRouter`.
//!
//! # Lifecycle
//!
//! ```text
//! Opening → Active → Draining → Closed
//!                  → Stalled  → Failed
//!                  → Expired  (auto-close after 20 s without renew)
//! ```
//!
//! See `docs/data-plane/relay.md § Stream Lifecycle`.

use bytes::{BufMut, Bytes, BytesMut};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{broadcast, mpsc};

use crate::forwarding::pipeline::{parse_rtp_header, ExtmapConfig};
use crate::forwarding::router::{RtpRouter};
use crate::relay::backpressure::{BackpressureState, BackpressureTracker};
use crate::relay::framing::{flags, RelayPacket, RelayPacketHeader, RELAY_PROTOCOL_VERSION};
use crate::relay::{RelayStreamEvent};
use crate::types::NodeId;

/// Auto-close deadline: streams not renewed within this period are expired.
pub const AUTO_CLOSE_DEADLINE_SECS: u64 = 20;

/// Drain window: wait this long after sending RELAY_FIN before hard-closing.
pub const DRAIN_WINDOW_MS: u64 = 500;

// ---------------------------------------------------------------------------
// Stream state (shared between task and control handle)
// ---------------------------------------------------------------------------

/// A handle to an active egress relay stream.
///
/// The control layer (connection manager) uses this to:
/// * Send RTP wire packets to the stream task.
/// * Signal renew (reset auto-close timer).
/// * Signal graceful close (RELAY_FIN).
pub struct EgressStreamHandle {
    /// Send RTP wire packets to the egress task (header already built).
    pub packet_tx:  mpsc::Sender<RelayWirePacket>,
    /// Update the auto-close deadline.
    pub renew_tx:   mpsc::Sender<()>,
    /// Trigger graceful close.
    pub close_tx:   mpsc::Sender<()>,
}

/// A single RTP wire packet to be relayed (relay header + SRTP payload).
pub struct RelayWirePacket {
    /// SRTP-encrypted RTP bytes (verbatim from forwarding engine).
    pub srtp_payload: Bytes,
    /// Set to true if this packet is a keyframe (sets `KEYFRAME` flag).
    pub is_keyframe:  bool,
    /// Publisher's SSRC (used to build relay header).
    pub ssrc:         u32,
    /// Publisher's peer_id (used to build relay header).
    pub peer_id:      u16,
}

// ---------------------------------------------------------------------------
// Egress stream task
// ---------------------------------------------------------------------------

/// Spawn an egress relay stream task.
///
/// Reads `RelayWirePacket`s from `packet_rx`, prepends the relay header,
/// and writes them to `send_stream`.  Handles backpressure and auto-close.
///
/// Returns an `EgressStreamHandle` for the connection manager to control the stream.
pub fn spawn_egress_stream(
    target_node:  NodeId,
    ssrc:         u32,
    send_stream:  quinn::SendStream,
    event_tx:     broadcast::Sender<RelayStreamEvent>,
) -> EgressStreamHandle {
    let (packet_tx, packet_rx) = mpsc::channel::<RelayWirePacket>(256);
    let (renew_tx,  renew_rx)  = mpsc::channel::<()>(8);
    let (close_tx,  close_rx)  = mpsc::channel::<()>(1);

    tokio::spawn(egress_task(
        target_node,
        ssrc,
        send_stream,
        packet_rx,
        renew_rx,
        close_rx,
        event_tx,
    ));

    EgressStreamHandle { packet_tx, renew_tx, close_tx }
}

async fn egress_task(
    target_node:  NodeId,
    ssrc:         u32,
    mut send:     quinn::SendStream,
    mut packet_rx: mpsc::Receiver<RelayWirePacket>,
    mut renew_rx:  mpsc::Receiver<()>,
    mut close_rx:  mpsc::Receiver<()>,
    event_tx:      broadcast::Sender<RelayStreamEvent>,
) {
    let mut backpress    = BackpressureTracker::new();
    let mut last_renewed = Instant::now();
    let deadline         = Duration::from_secs(AUTO_CLOSE_DEADLINE_SECS);

    let _ = event_tx.send(RelayStreamEvent::StreamOpened {
        target_node: target_node.clone(),
        ssrc,
    });

    loop {
        tokio::select! {
            biased; // check close/renew first

            // Graceful close signal
            _ = close_rx.recv() => {
                send_fin(&mut send, ssrc, &target_node, &event_tx).await;
                return;
            }

            // Lease renewal — reset auto-close deadline
            _ = renew_rx.recv() => {
                last_renewed = Instant::now();
            }

            // Incoming RTP packet to relay
            pkt = packet_rx.recv() => {
                let Some(pkt) = pkt else { break; };

                // Auto-close check
                if last_renewed.elapsed() > deadline {
                    tracing::info!(
                        ssrc,
                        target_node = %target_node,
                        "relay stream expired (not renewed) — sending FIN"
                    );
                    send_fin(&mut send, ssrc, &target_node, &event_tx).await;
                    return;
                }

                // Build relay frame: header + SRTP payload
                let mut flags_byte = 0u8;
                if pkt.is_keyframe { flags_byte |= flags::KEYFRAME; }

                let hdr = RelayPacketHeader {
                    version:        RELAY_PROTOCOL_VERSION,
                    flags:          flags_byte,
                    ssrc:           pkt.ssrc,
                    payload_length: pkt.srtp_payload.len() as u32,
                    peer_id:        pkt.peer_id,
                };

                let mut buf = BytesMut::with_capacity(12 + pkt.srtp_payload.len());
                hdr.encode(&mut buf);
                buf.put_slice(&pkt.srtp_payload);

                // Write to QUIC stream — non-blocking attempt.
                match send.write_all(&buf).await {
                    Ok(()) => {
                        backpress.record_success();
                    }
                    Err(e) => {
                        tracing::warn!(ssrc, target_node = %target_node, error = %e, "relay send error");
                        backpress.record_block();

                        match backpress.evaluate() {
                            BackpressureState::Failed => {
                                let reason = format!("backpressure/send error: {e}");
                                tracing::error!(ssrc, target_node = %target_node, %reason, "relay stream failed");
                                let _ = event_tx.send(RelayStreamEvent::StreamFailed {
                                    target_node: target_node.clone(),
                                    ssrc,
                                    reason,
                                });
                                return;
                            }
                            BackpressureState::Stalled => {
                                let _ = event_tx.send(RelayStreamEvent::StreamStalled {
                                    target_node: target_node.clone(),
                                    ssrc,
                                });
                            }
                            BackpressureState::Normal => {}
                        }
                    }
                }
            }
        }
    }

    // packet_rx was dropped — graceful close
    send_fin(&mut send, ssrc, &target_node, &event_tx).await;
}

/// Send a RELAY_FIN packet and finish the QUIC stream.
async fn send_fin(
    send:       &mut quinn::SendStream,
    ssrc:       u32,
    target_node: &NodeId,
    event_tx:   &broadcast::Sender<RelayStreamEvent>,
) {
    let fin_hdr = RelayPacketHeader {
        version:        RELAY_PROTOCOL_VERSION,
        flags:          flags::RELAY_FIN,
        ssrc,
        payload_length: 0,
        peer_id:        0,
    };
    let mut buf = BytesMut::with_capacity(12);
    fin_hdr.encode(&mut buf);

    let _ = send.write_all(&buf).await;
    let _ = send.finish();

    // Drain window: give receiver time to process in-flight packets.
    tokio::time::sleep(Duration::from_millis(DRAIN_WINDOW_MS)).await;

    let _ = event_tx.send(RelayStreamEvent::StreamClosed {
        target_node: target_node.clone(),
        ssrc,
    });
    tracing::debug!(ssrc, target_node = %target_node, "egress relay stream closed");
}

// ---------------------------------------------------------------------------
// Ingress stream task
// ---------------------------------------------------------------------------

/// Spawn an ingress relay stream task.
///
/// Reads relay frames from `recv_stream`, decodes `RelayPacket` headers,
/// and injects each SRTP payload into the local `RtpRouter`.
///
/// Stops when: RELAY_FIN received, stream reset, or connection lost.
pub fn spawn_ingress_stream(
    source_node: NodeId,
    recv_stream: quinn::RecvStream,
    router:      Arc<RtpRouter>,
    extmap:      ExtmapConfig,
    event_tx:    broadcast::Sender<RelayStreamEvent>,
) {
    tokio::spawn(ingress_task(source_node, recv_stream, router, extmap, event_tx));
}

async fn ingress_task(
    source_node: NodeId,
    mut recv:   quinn::RecvStream,
    router:     Arc<RtpRouter>,
    extmap:     ExtmapConfig,
    event_tx:   broadcast::Sender<RelayStreamEvent>,
) {
    tracing::debug!(source_node = %source_node, "ingress relay stream started");

    loop {
        // Read the 12-byte relay header.
        let mut hdr_buf = [0u8; 12];
        match recv.read_exact(&mut hdr_buf).await {
            Ok(()) => {}
            Err(e) => {
                tracing::debug!(source_node = %source_node, error = %e,
                    "ingress relay stream ended");
                break;
            }
        }

        let mut cursor = std::io::Cursor::new(&hdr_buf[..]);
        let hdr = match RelayPacketHeader::decode(&mut cursor) {
            Ok(h)  => h,
            Err(e) => {
                tracing::warn!(source_node = %source_node, error = %e,
                    "malformed relay header — dropping stream");
                break;
            }
        };

        // RELAY_FIN: peer closed the stream gracefully.
        if hdr.is_fin() {
            tracing::debug!(ssrc = hdr.ssrc, source_node = %source_node, "relay FIN received");
            break;
        }

        // Read payload.
        let payload_len = hdr.payload_length as usize;
        if payload_len == 0 { continue; }

        let mut payload_buf = vec![0u8; payload_len];
        match recv.read_exact(&mut payload_buf).await {
            Ok(()) => {}
            Err(e) => {
                tracing::warn!(source_node = %source_node, error = %e,
                    "relay payload read error — dropping stream");
                break;
            }
        }

        let payload = Bytes::from(payload_buf);

        // Inject into local forwarding engine.
        //
        // The relay payload is an SRTP-encrypted RTP packet from the publisher's
        // node.  We parse the RTP fixed header (always plaintext) to extract
        // SSRC, sequence, and extension layers, then call route_packet() which
        // applies the local Subscription Table, SSRC rewrite, SRTP re-encrypt,
        // and UDP send to local subscribers.
        if let Some(pkt) = parse_rtp_header(&payload, &extmap) {
            router.route_packet(&pkt);
        } else {
            tracing::trace!(source_node = %source_node, ssrc = hdr.ssrc,
                "relay: malformed RTP header in payload — dropping packet");
        }
    }

    // Drain window to allow in-flight packets to be processed.
    tokio::time::sleep(Duration::from_millis(DRAIN_WINDOW_MS)).await;

    let _ = event_tx.send(RelayStreamEvent::StreamClosed {
        target_node: source_node.clone(),
        ssrc:        0, // not per-SSRC on ingress; connection-level event
    });
    tracing::debug!(source_node = %source_node, "ingress relay stream task exited");
}

// ---------------------------------------------------------------------------
// Unit tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::relay::framing::RelayPacket;

    /// Verify RELAY_FIN header encoding.
    #[test]
    fn fin_header_roundtrip() {
        let hdr = RelayPacketHeader {
            version:        RELAY_PROTOCOL_VERSION,
            flags:          flags::RELAY_FIN,
            ssrc:           42,
            payload_length: 0,
            peer_id:        0,
        };
        let mut buf = BytesMut::with_capacity(12);
        hdr.encode(&mut buf);

        let mut cursor = std::io::Cursor::new(buf.as_ref());
        let decoded = RelayPacketHeader::decode(&mut cursor).expect("decode");
        assert!(decoded.is_fin());
        assert_eq!(decoded.ssrc, 42);
    }

    /// Verify data packet roundtrip (non-FIN).
    #[test]
    fn data_packet_roundtrip() {
        let payload = Bytes::from_static(b"srtp-encrypted-rtp");
        let pkt = RelayPacket {
            header: RelayPacketHeader {
                version:        RELAY_PROTOCOL_VERSION,
                flags:          flags::KEYFRAME,
                ssrc:           1000,
                payload_length: payload.len() as u32,
                peer_id:        7,
            },
            payload: payload.clone(),
        };
        let mut buf = BytesMut::new();
        pkt.encode(&mut buf);

        let mut cursor = std::io::Cursor::new(buf.as_ref());
        let decoded = RelayPacket::decode(&mut cursor).expect("decode");
        assert!(decoded.header.is_keyframe());
        assert!(!decoded.header.is_fin());
        assert_eq!(decoded.header.ssrc, 1000);
        assert_eq!(decoded.header.peer_id, 7);
        assert_eq!(decoded.payload, payload);
    }
}
