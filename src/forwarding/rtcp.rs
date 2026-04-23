//! RTCP engine — handles TWCC, PLI, FIR, and NACK feedback.
//!
//! The RTCP engine runs alongside the forwarding engine:
//! - Records TWCC arrival timestamps for each incoming RTP packet.
//! - Sends TWCC feedback to publishers at configurable intervals.
//! - Generates PLI/FIR requests (rate-limited) when keyframes are needed.
//! - Processes incoming NACK requests and delegates retransmission to the
//!   NACK buffer.
//!
//! All RTCP packet builders use direct byte serialisation — RTCP packets are
//! small (≤16 bytes for PLI/FIR) and have trivial structure.
//!
//! See `docs/data-plane/forwarding.md § PLI / FIR Generation`,
//!     `docs/data-plane/forwarding.md § TWCC Feedback`.

use dashmap::DashMap;
use std::collections::VecDeque;
use std::sync::Mutex;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

// ---------------------------------------------------------------------------
// Helpers — RTCP packet builders
// ---------------------------------------------------------------------------

/// Build a 12-byte RTCP PLI packet (RFC 4585 §6.3.1).
///
/// Format: V=2 P=0 FMT=1 PT=206 (PSFB) length=2 sender_ssrc=0 media_ssrc=ssrc
fn build_pli(media_ssrc: u32) -> Vec<u8> {
    let mut buf = Vec::with_capacity(12);
    // V=2, P=0, FMT=1 (PLI) → 0x81
    buf.push(0x81);
    // PT=206 (PSFB)
    buf.push(206);
    // Length in 32-bit words minus one = 2
    buf.extend_from_slice(&2u16.to_be_bytes());
    // Sender SSRC = 0 (not tracked at this layer)
    buf.extend_from_slice(&0u32.to_be_bytes());
    // Media source SSRC
    buf.extend_from_slice(&media_ssrc.to_be_bytes());
    buf
}

/// Build a 16-byte RTCP FIR packet (RFC 5104 §4.3.1).
///
/// Format: V=2 P=0 FMT=4 PT=206 length=3 sender_ssrc=0 media_ssrc=ssrc seq_nr=seq reserved=0
fn build_fir(media_ssrc: u32, seq: u8) -> Vec<u8> {
    let mut buf = Vec::with_capacity(16);
    // V=2, P=0, FMT=4 (FIR) → 0x84
    buf.push(0x84);
    // PT=206 (PSFB)
    buf.push(206);
    // Length in 32-bit words minus one. Packet is 20 bytes = 5 words → 5-1=4.
    buf.extend_from_slice(&4u16.to_be_bytes());
    // Sender SSRC = 0
    buf.extend_from_slice(&0u32.to_be_bytes());
    // Media source SSRC
    buf.extend_from_slice(&media_ssrc.to_be_bytes());
    // FCI: SSRC=media_ssrc Seq Nr=seq Reserved=0
    buf.extend_from_slice(&media_ssrc.to_be_bytes());
    buf.push(seq);
    buf.push(0);
    buf.push(0);
    buf.push(0);
    buf
}

// ---------------------------------------------------------------------------
// TWCC state (per publisher SSRC)
// ---------------------------------------------------------------------------

struct TwccState {
    /// Ring of (transport_seq, arrival_us).
    arrivals: VecDeque<(u16, u64)>,
}

impl TwccState {
    fn new() -> Self {
        Self { arrivals: VecDeque::new() }
    }
}

// ---------------------------------------------------------------------------
// Rate-limiter state
// ---------------------------------------------------------------------------

struct RateLimitState {
    last_sent: Option<Instant>,
}

impl RateLimitState {
    fn new() -> Self { Self { last_sent: None } }

    fn try_send(&mut self, min_interval: Duration) -> bool {
        match self.last_sent {
            None => { self.last_sent = Some(Instant::now()); true }
            Some(t) if t.elapsed() >= min_interval => {
                self.last_sent = Some(Instant::now()); true
            }
            _ => false,
        }
    }
}

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------

/// RTCP engine managing all RTCP feedback and statistics.
pub struct RtcpEngine {
    pli_interval:  Duration,
    fir_interval:  Duration,
    #[allow(dead_code)]
    twcc_interval: Duration,

    /// PLI rate state per publisher SSRC.
    pli_state: DashMap<u32, RateLimitState>,
    /// FIR rate state per publisher SSRC.
    fir_state: DashMap<u32, RateLimitState>,
    /// FIR sequence counter per SSRC (incremented with each FIR sent).
    fir_seq:   DashMap<u32, u8>,

    /// TWCC arrival records per publisher SSRC.
    /// Mutex protects the VecDeque — this is not on the hot path.
    twcc_state: DashMap<u32, Mutex<TwccState>>,
}

impl RtcpEngine {
    pub fn new(
        pli_interval_ms:        u64,
        fir_interval_ms:        u64,
        twcc_feedback_interval_ms: u64,
    ) -> Self {
        Self {
            pli_interval:  Duration::from_millis(pli_interval_ms),
            fir_interval:  Duration::from_millis(fir_interval_ms),
            twcc_interval: Duration::from_millis(twcc_feedback_interval_ms),
            pli_state:     DashMap::new(),
            fir_state:     DashMap::new(),
            fir_seq:       DashMap::new(),
            twcc_state:    DashMap::new(),
        }
    }

    // -----------------------------------------------------------------------
    // TWCC
    // -----------------------------------------------------------------------

    /// Record the arrival time of an RTP packet for TWCC feedback.
    ///
    /// Called on the hot path for every ingress packet that carries a
    /// transport-wide sequence number.
    pub fn record_twcc_arrival(&self, ssrc: u32, transport_seq: u16) {
        let now_us = Instant::now().elapsed().as_micros() as u64;
        let entry = self.twcc_state
            .entry(ssrc)
            .or_insert_with(|| Mutex::new(TwccState::new()));
        if let Ok(mut state) = entry.lock() {
            state.arrivals.push_back((transport_seq, now_us));
            // Cap at 1000 records to avoid unbounded growth.
            if state.arrivals.len() > 1000 {
                state.arrivals.pop_front();
            }
        }
    }

    /// Generate a minimal TWCC feedback payload and drain pending records.
    ///
    /// Returns `None` if no packets have been recorded since the last call.
    ///
    /// The returned bytes are a placeholder TWCC structure — real RFC 8888
    /// encoding will be implemented when the congestion controller is added.
    pub fn generate_twcc_feedback(&self, ssrc: u32) -> Option<Vec<u8>> {
        let entry = self.twcc_state.get(&ssrc)?;
        let mut state = entry.lock().ok()?;
        if state.arrivals.is_empty() {
            return None;
        }
        // Minimal serialisation: count(u16) + (seq u16, ts u64) * count
        let records: Vec<_> = state.arrivals.drain(..).collect();
        let count = records.len() as u16;
        let mut buf = Vec::with_capacity(2 + records.len() * 10);
        buf.extend_from_slice(&count.to_be_bytes());
        for (seq, ts) in records {
            buf.extend_from_slice(&seq.to_be_bytes());
            buf.extend_from_slice(&ts.to_be_bytes());
        }
        Some(buf)
    }

    // -----------------------------------------------------------------------
    // PLI / FIR
    // -----------------------------------------------------------------------

    /// Request a keyframe from a publisher — PLI (lightweight).
    ///
    /// Rate-limited to `pli_interval_ms` per SSRC.
    /// Returns the serialised RTCP PLI bytes, or `None` if rate-limited.
    pub fn request_pli(&self, ssrc: u32) -> Option<Vec<u8>> {
        let mut entry = self.pli_state
            .entry(ssrc)
            .or_insert_with(RateLimitState::new);

        if entry.try_send(self.pli_interval) {
            tracing::debug!(ssrc, "Sending PLI");
            Some(build_pli(ssrc))
        } else {
            None
        }
    }

    /// Request a full intra-coded keyframe — FIR (aggressive).
    ///
    /// Rate-limited to `fir_interval_ms` per SSRC.
    /// Returns the serialised RTCP FIR bytes, or `None` if rate-limited.
    pub fn request_fir(&self, ssrc: u32) -> Option<Vec<u8>> {
        let mut entry = self.fir_state
            .entry(ssrc)
            .or_insert_with(RateLimitState::new);

        if entry.try_send(self.fir_interval) {
            let seq = {
                let mut s = self.fir_seq.entry(ssrc).or_insert(0);
                let v = *s;
                *s = s.wrapping_add(1);
                v
            };
            tracing::debug!(ssrc, seq, "Sending FIR");
            Some(build_fir(ssrc, seq))
        } else {
            None
        }
    }

    // -----------------------------------------------------------------------
    // NACK delegation
    // -----------------------------------------------------------------------

    /// Receive an NACK from a subscriber and return the sequences to retransmit.
    ///
    /// Filtering against the NACK buffer happens in the router; this method
    /// just validates and forwards the sequence list.
    pub fn handle_nack(&self, _ssrc: u32, nack_sequences: &[u16]) -> Vec<u16> {
        nack_sequences.to_vec()
    }

    // -----------------------------------------------------------------------
    // Periodic RTCP feedback task
    // -----------------------------------------------------------------------

    /// Run the periodic TWCC feedback loop.
    ///
    /// For every publisher SSRC that has recorded arrivals, generates a TWCC
    /// feedback blob and sends it over `tx` as `(publisher_ssrc, rtcp_bytes)`.
    ///
    /// The pipeline (or a dedicated task) drains the channel and writes the
    /// bytes to the publisher's UDP socket.
    ///
    /// Runs until the receiver end of `tx` is dropped (channel closed).
    ///
    /// TODO(p2): Wire `tx` sender to the publisher's outbound path in
    /// `ForwardingPipeline`.  The subscriber's `peer_addr` is now available
    /// from the subscription table after `PeerAddrResolved`; re-use the same
    /// `UdpSender` that the router uses for egress.
    pub async fn run_feedback_task(
        &self,
        tx: mpsc::Sender<(u32, Vec<u8>)>,
    ) {
        let mut interval = tokio::time::interval(self.twcc_interval);

        loop {
            interval.tick().await;

            // Collect SSRCs that have pending arrivals.
            let ssrcs: Vec<u32> = self.twcc_state
                .iter()
                .map(|r| *r.key())
                .collect();

            for ssrc in ssrcs {
                if let Some(fb) = self.generate_twcc_feedback(ssrc) {
                    if tx.send((ssrc, fb)).await.is_err() {
                        // Receiver dropped — shut down the task.
                        tracing::info!("RTCP feedback task: channel closed, stopping");
                        return;
                    }
                }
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

    #[test]
    fn pli_first_call_succeeds() {
        let engine = RtcpEngine::new(500, 2000, 100);
        let pli = engine.request_pli(42);
        assert!(pli.is_some(), "first PLI must succeed");
        // Verify it's 12 bytes with correct RTCP header
        let bytes = pli.unwrap();
        assert_eq!(bytes.len(), 12);
        assert_eq!(bytes[0], 0x81, "V=2 P=0 FMT=1");
        assert_eq!(bytes[1], 206,  "PT=206 PSFB");
    }

    #[test]
    fn pli_rate_limited() {
        let engine = RtcpEngine::new(500, 2000, 100);
        assert!(engine.request_pli(42).is_some(), "first must succeed");
        // Immediate second call must be rate-limited (500 ms not elapsed).
        assert!(engine.request_pli(42).is_none(), "second must be rate-limited");
    }

    #[test]
    fn fir_first_call_succeeds() {
        let engine = RtcpEngine::new(500, 2000, 100);
        let fir = engine.request_fir(99);
        assert!(fir.is_some());
        let bytes = fir.unwrap();
        // RFC 5104 §4.3.1 FIR layout (all in 32-bit words):
        //   [0]  header (V=2,P=0,FMT=4,PT=206)  +  length=4
        //   [1]  sender SSRC (0)
        //   [2]  media source SSRC
        //   [3]  FCI: SSRC of requested source
        //   [4]  FCI: SeqNr(1B) + Reserved(3B)
        // Total = 5 × 4 = 20 bytes.
        assert_eq!(bytes.len(), 20, "FIR packet must be 20 bytes (RFC 5104 §4.3.1)");
        assert_eq!(bytes[0], 0x84, "V=2 P=0 FMT=4 (FIR)");
        assert_eq!(bytes[1], 206,  "PT=206 PSFB");
    }

    #[test]
    fn fir_rate_limited() {
        let engine = RtcpEngine::new(500, 2000, 100);
        assert!(engine.request_fir(99).is_some());
        assert!(engine.request_fir(99).is_none(), "second FIR rate-limited");
    }

    #[test]
    fn pli_and_fir_independent_ssrcs() {
        let engine = RtcpEngine::new(500, 2000, 100);
        assert!(engine.request_pli(1).is_some());
        assert!(engine.request_pli(2).is_some(), "different SSRC has own bucket");
    }

    #[test]
    fn twcc_record_and_drain() {
        let engine = RtcpEngine::new(500, 2000, 100);
        engine.record_twcc_arrival(42, 1001);
        engine.record_twcc_arrival(42, 1002);
        let fb = engine.generate_twcc_feedback(42).expect("should have feedback");
        // count(2) + 2 * (seq u16 + ts u64) = 2 + 2*10 = 22
        let count = u16::from_be_bytes([fb[0], fb[1]]);
        assert_eq!(count, 2);
    }

    #[test]
    fn twcc_drain_clears_state() {
        let engine = RtcpEngine::new(500, 2000, 100);
        engine.record_twcc_arrival(42, 5);
        let _ = engine.generate_twcc_feedback(42);
        // Second call should have nothing.
        assert!(engine.generate_twcc_feedback(42).is_none());
    }

    #[test]
    fn handle_nack_returns_sequences() {
        let engine = RtcpEngine::new(500, 2000, 100);
        let seqs = engine.handle_nack(42, &[100, 101, 105]);
        assert_eq!(seqs, vec![100, 101, 105]);
    }
}
