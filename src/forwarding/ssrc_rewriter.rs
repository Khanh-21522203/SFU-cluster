//! SSRC rewriting and sequence number continuity.
//!
//! Each subscriber sees a stable SSRC (not the publisher's SSRC) to avoid
//! confusion when switching between simulcast layers or publishers.
//! The rewriter also maintains sequence number continuity across switches.
//!
//! See `docs/data-plane/forwarding.md § SSRC Rewriter`.

use crate::types::PeerId;

/// Map of per-subscriber SSRC rewrite state.
pub struct SsrcRewriterMap {
    // TODO: HashMap<(PeerId, u32 /*remap_ssrc*/), RewriteState>
}

/// Rewrite state for a single SSRC-to-subscriber mapping.
struct RewriteState {
    /// The outgoing SSRC the subscriber sees.
    _remap_ssrc:       u32,
    /// Last sequence number sent to this subscriber (for continuity).
    _last_seq_sent:    u16,
    /// Offset to add to publisher's seq to get subscriber's seq.
    _seq_offset:       i32,
    /// Last timestamp sent (for timestamp adjustment).
    _last_ts_sent:     u32,
    /// Timestamp offset.
    _ts_offset:        i32,
}

impl SsrcRewriterMap {
    pub fn new() -> Self {
        Self {}
    }

    /// Rewrite SSRC and adjust sequence/timestamp for a packet being forwarded.
    ///
    /// Returns the rewritten SSRC, sequence, and timestamp.
    ///
    /// Called on the hot path — must not allocate.
    pub fn rewrite(
        &self,
        _publisher_ssrc:  u32,
        _publisher_seq:   u16,
        _publisher_ts:    u32,
        _subscriber_id:   &PeerId,
        _remap_ssrc:      u32,
    ) -> (u32, u16, u32) {
        // TODO: Look up or create RewriteState for this (subscriber, remap_ssrc)
        // TODO: Compute output seq = publisher_seq + seq_offset
        // TODO: Compute output ts  = publisher_ts + ts_offset
        // TODO: Handle seq wrap-around (u16 overflow)
        // TODO: Return (remap_ssrc, new_seq, new_ts)
        todo!("Implement SSRC rewrite")
    }

    /// Reset rewrite state when switching simulcast layers.
    ///
    /// Adjusts the offset so the subscriber sees continuous sequence numbers.
    pub fn handle_layer_switch(
        &self,
        _subscriber_id:  &PeerId,
        _remap_ssrc:     u32,
        _new_pub_seq:    u16,
        _new_pub_ts:     u32,
    ) {
        // TODO: Update seq_offset and ts_offset to maintain continuity
        todo!("Implement layer switch handling")
    }
}

impl Default for SsrcRewriterMap {
    fn default() -> Self {
        Self::new()
    }
}
