//! NACK ring buffer for RTP packet retransmission.
//!
//! Stores recent RTP packets per SSRC so they can be retransmitted
//! when a NACK is received from a subscriber.
//!
//! Design: one fixed-capacity ring buffer per publisher SSRC, indexed by
//! `sequence % capacity`.  Oldest entries are silently overwritten when
//! the ring fills.  Packets older than `max_age_ms` are treated as evicted.
//!
//! See `docs/data-plane/forwarding.md § NACK Buffer`.

use bytes::Bytes;
use dashmap::DashMap;
use std::time::Instant;

// ---------------------------------------------------------------------------
// Per-SSRC ring buffer
// ---------------------------------------------------------------------------

struct NackSlot {
    /// The RTP sequence number stored in this slot.
    sequence:    u16,
    /// Encrypted packet payload (ready for retransmit, no re-encryption needed).
    payload:     Bytes,
    /// Wall-clock time of insertion (for age-based expiry).
    inserted_at: Instant,
}

struct NackRingBuffer {
    /// Fixed-size slot array; slot index = `sequence % capacity`.
    slots:      Vec<Option<NackSlot>>,
    capacity:   usize,
    /// Maximum age before a stored packet is considered evicted.
    max_age_ms: u64,
}

impl NackRingBuffer {
    fn new(capacity: usize, max_age_ms: u64) -> Self {
        let mut slots = Vec::with_capacity(capacity);
        for _ in 0..capacity {
            slots.push(None);
        }
        Self { slots, capacity, max_age_ms }
    }

    /// Store a packet.  Silently overwrites whatever was in this slot before.
    fn store(&mut self, sequence: u16, payload: Bytes) {
        let idx = (sequence as usize) % self.capacity;
        self.slots[idx] = Some(NackSlot {
            sequence,
            payload,
            inserted_at: Instant::now(),
        });
    }

    /// Retrieve a packet.
    ///
    /// Returns `None` if:
    /// - The slot holds a different sequence number (ring wrapped around).
    /// - The packet is older than `max_age_ms`.
    fn get(&self, sequence: u16) -> Option<Bytes> {
        let idx = (sequence as usize) % self.capacity;
        let slot = self.slots[idx].as_ref()?;

        // Sequence mismatch → ring wrapped, old entry.
        if slot.sequence != sequence {
            return None;
        }

        // Age check.
        if slot.inserted_at.elapsed().as_millis() as u64 > self.max_age_ms {
            return None;
        }

        Some(slot.payload.clone())
    }
}

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------

/// Map of per-SSRC NACK ring buffers.
///
/// `DashMap` provides shard-level locking so different publisher SSRCs can
/// be accessed concurrently without contention.
pub struct NackBufferMap {
    buffers:    DashMap<u32, NackRingBuffer>,
    capacity:   usize,
    max_age_ms: u64,
}

impl NackBufferMap {
    /// Create a new map.
    ///
    /// * `max_packets` — ring buffer size per SSRC (default 2048).
    /// * `max_age_ms`  — maximum packet age for retransmission (default 200 ms).
    pub fn new(max_packets: usize, max_age_ms: u64) -> Self {
        Self {
            buffers: DashMap::new(),
            capacity: max_packets,
            max_age_ms,
        }
    }

    /// Store an encrypted RTP packet for potential NACK retransmission.
    ///
    /// Called on the hot path for every forwarded packet.
    /// Creates a new ring buffer for the SSRC lazily on first use.
    pub fn store(&self, ssrc: u32, sequence: u16, payload: &[u8]) {
        self.buffers
            .entry(ssrc)
            .or_insert_with(|| NackRingBuffer::new(self.capacity, self.max_age_ms))
            .value_mut()
            .store(sequence, Bytes::copy_from_slice(payload));
    }

    /// Retrieve a stored packet for NACK retransmission.
    ///
    /// Returns `None` if the packet has been evicted (ring wrapped or too old).
    pub fn get(&self, ssrc: u32, sequence: u16) -> Option<Bytes> {
        self.buffers.get(&ssrc)?.get(sequence)
    }

    /// Remove the ring buffer for an SSRC (publisher left).
    pub fn remove_ssrc(&self, ssrc: u32) {
        self.buffers.remove(&ssrc);
    }
}

impl Default for NackBufferMap {
    fn default() -> Self {
        Self::new(2048, 200)
    }
}

// ---------------------------------------------------------------------------
// Unit tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn store_and_retrieve() {
        let map = NackBufferMap::new(256, 200);
        map.store(42, 1000, b"hello");
        let pkt = map.get(42, 1000).expect("should find packet");
        assert_eq!(&pkt[..], b"hello");
    }

    #[test]
    fn unknown_ssrc_returns_none() {
        let map = NackBufferMap::new(256, 200);
        assert!(map.get(99, 1).is_none());
    }

    #[test]
    fn unknown_sequence_returns_none() {
        let map = NackBufferMap::new(256, 200);
        map.store(42, 1000, b"data");
        assert!(map.get(42, 1001).is_none());
    }

    #[test]
    fn ring_wraparound_evicts_old_entries() {
        // capacity = 4, so seq % 4 maps to same slot as seq + 4
        let map = NackBufferMap::new(4, 200);
        map.store(42, 0, b"pkt-0");
        // Overwrite slot 0 with seq=4
        map.store(42, 4, b"pkt-4");
        // seq=0 should now be evicted (slot has seq=4)
        assert!(map.get(42, 0).is_none(), "seq=0 should be overwritten");
        // seq=4 should still be there
        assert!(map.get(42, 4).is_some());
    }

    #[test]
    fn multiple_ssrcs_are_independent() {
        let map = NackBufferMap::new(256, 200);
        map.store(10, 100, b"a");
        map.store(20, 100, b"b");
        assert_eq!(&map.get(10, 100).unwrap()[..], b"a");
        assert_eq!(&map.get(20, 100).unwrap()[..], b"b");
    }

    #[test]
    fn remove_ssrc_clears_buffer() {
        let map = NackBufferMap::new(256, 200);
        map.store(42, 1, b"x");
        map.remove_ssrc(42);
        assert!(map.get(42, 1).is_none());
    }
}
