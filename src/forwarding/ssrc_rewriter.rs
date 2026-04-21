//! SSRC rewriting and sequence number continuity.
//!
//! Each subscriber sees a stable SSRC (not the publisher's SSRC) to avoid
//! confusion when switching between simulcast layers or publishers.
//! The rewriter also maintains sequence number continuity across source switches.
//!
//! See `docs/data-plane/forwarding.md § SSRC Rewriting`.

use crate::types::PeerId;
use dashmap::DashMap;

// ---------------------------------------------------------------------------
// Internal state
// ---------------------------------------------------------------------------

/// Per-(subscriber, egress_ssrc) rewrite state.
#[derive(Debug)]
struct RewriteState {
    /// The outgoing SSRC the subscriber will see (constant for the lifetime
    /// of the subscription, assigned by Subscription Engine).
    remap_ssrc: u32,
    /// Last output sequence number sent to this subscriber.
    last_seq_sent: u16,
    /// Additive offset: `output_seq = publisher_seq.wrapping_add(seq_offset as u16)`.
    seq_offset: i32,
    /// Last output RTP timestamp sent.
    last_ts_sent: u32,
    /// Additive offset: `output_ts = publisher_ts.wrapping_add(ts_offset as u32)`.
    ts_offset: i32,
    /// True after the first packet has been processed.
    initialized: bool,
}

impl RewriteState {
    fn new(remap_ssrc: u32) -> Self {
        Self {
            remap_ssrc,
            last_seq_sent: 0,
            seq_offset: 0,
            last_ts_sent: 0,
            ts_offset: 0,
            initialized: false,
        }
    }
}

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------

/// Map of per-(subscriber, egress_ssrc) SSRC rewrite state.
///
/// Uses `DashMap` for shard-locked concurrent access without a single global
/// mutex — matches the lock-free requirement for the forwarding hot path.
pub struct SsrcRewriterMap {
    /// Key: `(subscriber_id_str, remap_ssrc)` — a unique stable subscription.
    state: DashMap<(String, u32), RewriteState>,
}

impl SsrcRewriterMap {
    pub fn new() -> Self {
        Self { state: DashMap::new() }
    }

    /// Rewrite SSRC and adjust sequence/timestamp for one egress hop.
    ///
    /// On the **first packet** for a subscription the offsets are 0, so the
    /// subscriber's sequence space starts at `publisher_seq`.  On subsequent
    /// packets the offset keeps the sequence monotonically increasing.
    ///
    /// Returns `(out_ssrc, out_seq, out_ts)`.
    ///
    /// # Hot path — must not heap-allocate in the common case.
    #[inline]
    pub fn rewrite(
        &self,
        _publisher_ssrc: u32,
        publisher_seq:   u16,
        publisher_ts:    u32,
        subscriber_id:   &PeerId,
        remap_ssrc:      u32,
    ) -> (u32, u16, u32) {
        let key = (subscriber_id.0.clone(), remap_ssrc);

        let mut entry = self.state
            .entry(key)
            .or_insert_with(|| RewriteState::new(remap_ssrc));

        let state = entry.value_mut();

        if !state.initialized {
            // First packet: use publisher's seq/ts directly (offset = 0).
            state.seq_offset  = 0;
            state.ts_offset   = 0;
            state.initialized = true;
        }

        // Apply offsets with wrapping arithmetic (u16 / u32 roll over naturally).
        let out_seq = publisher_seq.wrapping_add(state.seq_offset as u16);
        let out_ts  = publisher_ts.wrapping_add(state.ts_offset as u32);

        state.last_seq_sent = out_seq;
        state.last_ts_sent  = out_ts;

        (remap_ssrc, out_seq, out_ts)
    }

    /// Adjust rewrite offsets after a simulcast source switch.
    ///
    /// Called when the upstream source delivering `remap_ssrc` changes (e.g.
    /// relay path failover or simulcast layer switch to a different SSRC).
    /// Computes new offsets so the subscriber's sequence and timestamp spaces
    /// continue monotonically from where they left off.
    ///
    /// A PLI should be sent by the RTCP engine immediately after this call.
    pub fn handle_layer_switch(
        &self,
        subscriber_id: &PeerId,
        remap_ssrc:    u32,
        new_pub_seq:   u16,
        new_pub_ts:    u32,
    ) {
        let key = (subscriber_id.0.clone(), remap_ssrc);

        if let Some(mut entry) = self.state.get_mut(&key) {
            let state = entry.value_mut();

            if state.initialized {
                // Continue from last_seq_sent + 1.
                let next_out_seq = state.last_seq_sent.wrapping_add(1);
                // seq_offset is stored as i32 but applied with wrapping u16 add.
                state.seq_offset = next_out_seq.wrapping_sub(new_pub_seq) as i32;

                // Keep timestamp continuous too.
                let next_out_ts = state.last_ts_sent.wrapping_add(1);
                state.ts_offset = next_out_ts.wrapping_sub(new_pub_ts) as i32;
            }
            // If not yet initialized the switch is a no-op: first packet will
            // start fresh.
        }
        // If the key doesn't exist the subscription hasn't seen traffic yet;
        // the first packet will initialize offsets to 0 (correct).
    }

    /// Remove state for a subscription that has been torn down.
    pub fn remove(&self, subscriber_id: &PeerId, remap_ssrc: u32) {
        self.state.remove(&(subscriber_id.0.clone(), remap_ssrc));
    }
}

impl Default for SsrcRewriterMap {
    fn default() -> Self {
        Self::new()
    }
}

// ---------------------------------------------------------------------------
// Unit tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::PeerId;

    fn peer(s: &str) -> PeerId { PeerId(s.to_string()) }

    #[test]
    fn first_packet_zero_offset() {
        let map = SsrcRewriterMap::new();
        let (ssrc, seq, ts) = map.rewrite(42, 1000, 90000, &peer("alice"), 7001);
        assert_eq!(ssrc, 7001);
        assert_eq!(seq, 1000);   // no offset yet
        assert_eq!(ts, 90000);
    }

    #[test]
    fn sequence_continuity_across_packets() {
        let map = SsrcRewriterMap::new();
        let p = peer("bob");
        map.rewrite(42, 100, 1000, &p, 7001);
        let (_, seq2, _) = map.rewrite(42, 101, 1160, &p, 7001);
        assert_eq!(seq2, 101);   // offset=0 → same as publisher
        let (_, seq3, _) = map.rewrite(42, 102, 1320, &p, 7001);
        assert_eq!(seq3, 102);
    }

    #[test]
    fn sequence_continuity_after_layer_switch() {
        let map = SsrcRewriterMap::new();
        let p = peer("carol");

        // Deliver seq 100..104 from source A.
        for i in 100u16..=104 {
            map.rewrite(42, i, i as u32 * 160, &p, 7001);
        }
        // last_seq_sent = 104

        // Source switches to B which starts at seq=800.
        map.handle_layer_switch(&p, 7001, 800, 80000);

        // Next packet from B (seq=800) must appear as seq=105 to subscriber.
        let (_, out_seq, _) = map.rewrite(99, 800, 80000, &p, 7001);
        assert_eq!(out_seq, 105, "subscriber must see continuous sequence");
    }

    #[test]
    fn sequence_wraps_correctly() {
        let map = SsrcRewriterMap::new();
        let p = peer("dave");

        // Start near u16::MAX
        map.rewrite(42, u16::MAX - 1, 0, &p, 7002);
        map.rewrite(42, u16::MAX,     1, &p, 7002);

        // Publisher sends seq=0 next (wrapped).
        let (_, out_seq, _) = map.rewrite(42, 0, 2, &p, 7002);
        // With offset=0 this should still be 0 (offset is 0 throughout).
        assert_eq!(out_seq, 0);
    }

    #[test]
    fn different_subscribers_are_independent() {
        let map = SsrcRewriterMap::new();
        let a  = peer("alice");
        let b  = peer("bob");

        // Alice switches, Bob doesn't.
        map.rewrite(42, 50, 5000, &a, 7001);
        map.rewrite(42, 50, 5000, &b, 7002);

        map.handle_layer_switch(&a, 7001, 200, 20000);

        let (_, a_seq, _) = map.rewrite(99, 200, 20000, &a, 7001);
        let (_, b_seq, _) = map.rewrite(42,  51,  5160, &b, 7002);
        assert_eq!(a_seq, 51,  "alice: continuous after switch");
        assert_eq!(b_seq, 51,  "bob: unaffected");
    }
}
