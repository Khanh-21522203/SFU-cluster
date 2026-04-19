//! RTCP engine — handles TWCC, PLI, FIR, NACK, and SR/RR.
//!
//! The RTCP engine runs alongside the forwarding engine:
//! - Records TWCC arrival timestamps for each incoming RTP packet.
//! - Sends TWCC feedback to publishers at configurable intervals.
//! - Generates PLI/FIR requests (rate-limited) when keyframes are needed.
//! - Processes incoming NACK requests and triggers retransmission.
//!
//! See `docs/data-plane/forwarding.md § RTCP`.

/// RTCP engine managing all RTCP feedback and statistics.
pub struct RtcpEngine {
    // TODO: TWCC state (per publisher: arrival timestamps, base sequence)
    // TODO: PLI rate limiter (configurable interval, default 500 ms)
    // TODO: FIR rate limiter (configurable interval, default 2000 ms)
    // TODO: SR/RR generator (periodic sender/receiver reports)
}

impl RtcpEngine {
    pub fn new(
        _pli_interval_ms: u64,
        _fir_interval_ms: u64,
        _twcc_feedback_interval_ms: u64,
    ) -> Self {
        Self {}
    }

    /// Record the arrival time of an RTP packet for TWCC feedback.
    ///
    /// Called on the hot path for every ingress packet.
    pub fn record_twcc_arrival(&self, _ssrc: u32, _transport_seq: u16) {
        // TODO: Store (transport_seq, arrival_time_us) in TWCC state
        todo!("Implement TWCC arrival recording")
    }

    /// Generate TWCC feedback packet for a publisher.
    ///
    /// Called periodically (default: every 100 ms).
    pub fn generate_twcc_feedback(&self, _ssrc: u32) -> Option<Vec<u8>> {
        // TODO: Build TWCC feedback message (RTCP transport-cc)
        // TODO: Include all arrival timestamps since last feedback
        // TODO: Clear recorded timestamps
        todo!("Implement TWCC feedback generation")
    }

    /// Request a keyframe from a publisher (PLI).
    ///
    /// Rate-limited: at most one PLI per `pli_interval_ms`.
    pub fn request_pli(&self, _ssrc: u32) -> Option<Vec<u8>> {
        // TODO: Check rate limiter
        // TODO: Build PLI RTCP packet
        // TODO: Increment sfu_pli_sent_total metric
        todo!("Implement PLI request")
    }

    /// Request a keyframe from a publisher (FIR).
    ///
    /// More aggressive than PLI. Rate-limited: at most one per `fir_interval_ms`.
    pub fn request_fir(&self, _ssrc: u32) -> Option<Vec<u8>> {
        // TODO: Check rate limiter
        // TODO: Build FIR RTCP packet
        todo!("Implement FIR request")
    }

    /// Handle incoming NACK from a subscriber.
    ///
    /// Returns the list of sequence numbers to retransmit.
    pub fn handle_nack(&self, _ssrc: u32, _nack_sequences: &[u16]) -> Vec<u16> {
        // TODO: Filter sequences that are still in NACK buffer
        // TODO: Return retransmittable sequences
        todo!("Implement NACK handling")
    }
}
