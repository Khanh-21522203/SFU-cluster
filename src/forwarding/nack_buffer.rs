//! NACK ring buffer for RTP packet retransmission.
//!
//! Stores recent RTP packets per SSRC so they can be retransmitted
//! when a NACK is received from a subscriber.
//!
//! See `docs/data-plane/forwarding.md § NACK Buffer`.

/// Map of per-SSRC NACK ring buffers.
pub struct NackBufferMap {
    // TODO: HashMap<u32 /*ssrc*/, NackRingBuffer>
    // TODO: Configurable via config.forwarding.nack_buffer_packets
}

impl NackBufferMap {
    pub fn new(_max_packets: u32, _max_age_ms: u64) -> Self {
        Self {}
    }

    /// Store a packet in the ring buffer for potential NACK retransmission.
    ///
    /// Called on the hot path for every ingress RTP packet.
    pub fn store(&self, _ssrc: u32, _sequence: u16, _payload: &[u8]) {
        // TODO: Find or create ring buffer for this SSRC
        // TODO: Store at (sequence % buffer_size) position
        // TODO: Record insertion timestamp for age-based expiry
        todo!("Implement store")
    }

    /// Retrieve a previously stored packet for NACK retransmission.
    ///
    /// Returns None if the packet has been evicted from the ring buffer.
    pub fn get(&self, _ssrc: u32, _sequence: u16) -> Option<bytes::Bytes> {
        // TODO: Look up ring buffer for this SSRC
        // TODO: Check if sequence is still in buffer (not wrapped out)
        // TODO: Check age (drop if older than nack_buffer_ms)
        // TODO: Return packet payload
        todo!("Implement get")
    }
}
