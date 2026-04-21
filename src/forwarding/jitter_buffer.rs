//! Optional jitter buffer for reordering RTP packets before the router.
//!
//! Disabled by default (`jitter_buffer_ms = 0`). When enabled, adds a small
//! delay to absorb network jitter and deliver packets in RTP sequence order.
//!
//! # Design
//!
//! One `JitterBuffer` instance is used per SFU node.  Packets from all SSRCs
//! share the buffer, keyed by `(ssrc, sequence)`.  `drain_ready` releases
//! packets whose deadline has passed, in per-SSRC sequence order.
//!
//! When `target_delay_ms == 0` the buffer operates in **pass-through mode**:
//! `insert` stores the packet and `drain_ready` immediately returns it,
//! adding zero latency.
//!
//! Packets that arrive after the window has advanced (i.e. their sequence
//! number is older than the earliest buffered sequence for the same SSRC)
//! are counted as **late drops** and discarded.
//!
//! See `docs/data-plane/forwarding.md § Jitter Buffer`.

use bytes::Bytes;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

// ---------------------------------------------------------------------------
// Internal structures
// ---------------------------------------------------------------------------

/// Composite key: ordered by (ssrc, sequence) so we drain in per-SSRC order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct PacketKey {
    ssrc:     u32,
    sequence: u16,
}

struct BufferedPacket {
    timestamp:  u32,
    payload:    Bytes,
    arrived_at: Instant,
}

struct JitterBufferInner {
    slots: BTreeMap<PacketKey, BufferedPacket>,
    /// Highest sequence number already drained per SSRC.
    /// A new packet is a late arrival if its sequence ≤ last_drained.
    last_drained: std::collections::HashMap<u32, u16>,
}

impl JitterBufferInner {
    fn new() -> Self {
        Self {
            slots:        BTreeMap::new(),
            last_drained: std::collections::HashMap::new(),
        }
    }
}

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------

/// Per-node jitter buffer.
///
/// Thread-safe via an internal `Mutex`.  The lock is held only for the
/// duration of a single insert or drain call — never across an `.await`.
pub struct JitterBuffer {
    target_delay: Duration,
    inner:        Mutex<JitterBufferInner>,
    /// Total late-arriving packets discarded.
    pub late_drops: AtomicU64,
}

impl JitterBuffer {
    /// Create a new jitter buffer.
    ///
    /// Setting `target_delay_ms = 0` enables pass-through mode (zero latency).
    pub fn new(target_delay_ms: u64) -> Self {
        Self {
            target_delay: Duration::from_millis(target_delay_ms),
            inner:        Mutex::new(JitterBufferInner::new()),
            late_drops:   AtomicU64::new(0),
        }
    }

    /// Insert a packet into the jitter buffer.
    ///
    /// If the packet's sequence number is older than the earliest sequence
    /// number currently in the buffer for the same SSRC, the packet is
    /// discarded as a **late arrival** and `late_drops` is incremented.
    pub fn insert(&self, ssrc: u32, sequence: u16, timestamp: u32, payload: &[u8]) {
        let Ok(mut inner) = self.inner.lock() else { return };

        // Late-arrival check: drop packets whose sequence has already been
        // drained.  Comparison uses RFC 3550 half-space arithmetic so it
        // handles 16-bit wrap-around correctly.
        //
        // `is_seq_before(seq, last + 1)` ⟺ seq ≤ last_drained[ssrc].
        if let Some(&last) = inner.last_drained.get(&ssrc) {
            if is_seq_before(sequence, last.wrapping_add(1)) {
                self.late_drops.fetch_add(1, Ordering::Relaxed);
                tracing::trace!(ssrc, sequence, last, "jitter buffer: late drop");
                return;
            }
        }

        let key = PacketKey { ssrc, sequence };
        inner.slots.insert(key, BufferedPacket {
            timestamp,
            payload:    Bytes::copy_from_slice(payload),
            arrived_at: Instant::now(),
        });
    }

    /// Drain packets that are past their delay deadline.
    ///
    /// Returns packets in ascending `(ssrc, sequence)` order.
    /// Each element: `(ssrc, sequence, timestamp, payload)`.
    ///
    /// In pass-through mode (`target_delay_ms == 0`) all inserted packets
    /// are returned immediately.
    pub fn drain_ready(&self) -> Vec<(u32, u16, u32, Bytes)> {
        let mut result = Vec::new();
        let Ok(mut inner) = self.inner.lock() else { return result };

        let now = Instant::now();
        let mut to_remove = Vec::new();

        for (key, pkt) in inner.slots.iter() {
            if now >= pkt.arrived_at + self.target_delay {
                to_remove.push(*key);
                result.push((key.ssrc, key.sequence, pkt.timestamp, pkt.payload.clone()));
            }
        }

        for key in &to_remove {
            inner.slots.remove(key);
        }

        // Advance the last_drained watermark to the highest sequence drained
        // per SSRC.  Because to_remove is collected from a BTreeMap it is
        // already in ascending (ssrc, seq) order, so the last entry per SSRC
        // is the highest sequence.
        for key in &to_remove {
            let entry = inner.last_drained.entry(key.ssrc).or_insert(key.sequence);
            if is_seq_before(*entry, key.sequence) {
                *entry = key.sequence;
            }
        }

        result
    }

    /// Current number of buffered packets.
    pub fn buffered_count(&self) -> usize {
        self.inner.lock().map(|g| g.slots.len()).unwrap_or(0)
    }

    /// Total packets discarded as late arrivals since creation.
    pub fn late_drop_count(&self) -> u64 {
        self.late_drops.load(Ordering::Relaxed)
    }
}

// ---------------------------------------------------------------------------
// Sequence number comparison (handles 16-bit wrap)
// ---------------------------------------------------------------------------

/// Returns true if `a` is strictly before `b` in the sequence space.
///
/// Uses the RFC 3550 half-space convention: `a < b` if
/// `(b - a) mod 2^16 < 2^15`.
#[inline]
fn is_seq_before(a: u16, b: u16) -> bool {
    let diff = b.wrapping_sub(a);
    diff > 0 && diff < 0x8000
}

// ---------------------------------------------------------------------------
// Unit tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn passthrough_returns_immediately() {
        let buf = JitterBuffer::new(0);
        buf.insert(42, 100, 9000, b"payload");
        let ready = buf.drain_ready();
        assert_eq!(ready.len(), 1);
        assert_eq!(ready[0].0, 42);
        assert_eq!(ready[0].1, 100);
        assert_eq!(&ready[0].3[..], b"payload");
    }

    #[test]
    fn reorder_within_window() {
        let buf = JitterBuffer::new(0);
        buf.insert(42, 102, 9320, b"c");
        buf.insert(42, 100, 9000, b"a");
        buf.insert(42, 101, 9160, b"b");

        let ready = buf.drain_ready();
        assert_eq!(ready.len(), 3);
        assert_eq!(ready[0].1, 100);
        assert_eq!(ready[1].1, 101);
        assert_eq!(ready[2].1, 102);
    }

    #[test]
    fn nonzero_delay_holds_packets() {
        let buf = JitterBuffer::new(10_000); // 10 s
        buf.insert(42, 1, 0, b"x");
        assert_eq!(buf.drain_ready().len(), 0, "packet must be held");
        assert_eq!(buf.buffered_count(), 1);
    }

    #[test]
    fn late_packet_is_dropped() {
        let buf = JitterBuffer::new(0);
        // seq=10 arrives first, advances the min
        buf.insert(42, 10, 100, b"normal");
        let _ = buf.drain_ready(); // drain seq=10
        // seq=5 arrives after seq=10 has been drained — it's late
        buf.insert(42, 5, 50, b"late");
        assert_eq!(buf.late_drop_count(), 1);
        assert_eq!(buf.drain_ready().len(), 0, "late packet must not appear");
    }

    #[test]
    fn different_ssrcs_independent() {
        let buf = JitterBuffer::new(0);
        buf.insert(10, 1, 100, b"ssrc-10");
        buf.insert(20, 1, 200, b"ssrc-20");
        let ready = buf.drain_ready();
        assert_eq!(ready.len(), 2);
        let ssrcs: Vec<u32> = ready.iter().map(|r| r.0).collect();
        assert!(ssrcs.contains(&10));
        assert!(ssrcs.contains(&20));
    }

    #[test]
    fn drain_removes_from_buffer() {
        let buf = JitterBuffer::new(0);
        buf.insert(42, 5, 0, b"data");
        let _ = buf.drain_ready();
        assert_eq!(buf.buffered_count(), 0);
    }

    #[test]
    fn is_seq_before_basic() {
        assert!(is_seq_before(100, 101));
        assert!(!is_seq_before(101, 100));
        // Wrap-around: 65535 -> 0
        assert!(is_seq_before(65535, 0));
        assert!(!is_seq_before(0, 65535));
    }
}
