//! Optional jitter buffer for reordering RTP packets.
//!
//! Disabled by default (`jitter_buffer_ms = 0`). When enabled, adds
//! a small delay to absorb network jitter and deliver packets in order.
//!
//! See `docs/data-plane/forwarding.md § Jitter Buffer`.

/// Per-SSRC jitter buffer for packet reordering.
pub struct JitterBuffer {
    // TODO: Sorted buffer (by sequence number)
    // TODO: Configurable delay (jitter_buffer_ms)
    // TODO: Auto-adaptation based on observed jitter
}

impl JitterBuffer {
    /// Create a new jitter buffer.
    /// If `target_delay_ms` is 0, the buffer is effectively disabled (pass-through).
    pub fn new(_target_delay_ms: u64) -> Self {
        Self {}
    }

    /// Insert a packet into the jitter buffer.
    pub fn insert(&self, _ssrc: u32, _sequence: u16, _timestamp: u32, _payload: &[u8]) {
        todo!("Implement jitter buffer insert")
    }

    /// Drain packets that are ready for forwarding (past their delay deadline).
    pub fn drain_ready(&self) -> Vec<(u32, u16, u32, bytes::Bytes)> {
        // Returns: Vec<(ssrc, sequence, timestamp, payload)>
        todo!("Implement jitter buffer drain")
    }
}
