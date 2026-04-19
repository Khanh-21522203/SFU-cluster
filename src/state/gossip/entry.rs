//! GossipEntry — the data model for gossip-disseminated state.
//!
//! Each entry has a versioned key, TTL, and origin node.
//! Conflict resolution: highest version wins (last-write-wins);
//! ties broken by `updated_at_unix_ms`.
//!
//! ## Wire serialization note
//!
//! `expires_at` is stored as a process-local `Instant` for fast comparison.
//! It is **not** serialized on the wire. When transmitting a gossip entry,
//! call `remaining_ttl_ms()` to get the remaining TTL and send that.
//! When receiving, call `GossipEntry::with_remaining_ttl_ms(...)` to reconstruct
//! the local `Instant` from the received remaining TTL.
//!
//! See `docs/control-plane/state-store.md § Gossip Entry Model`.

use crate::types::NodeId;
use std::time::{Duration, Instant};

/// A single gossip entry stored in the local cache and disseminated
/// to peers via the SWIM protocol's piggyback mechanism.
#[derive(Debug, Clone)]
pub struct GossipEntry {
    /// Hierarchical key (e.g., "node/capacity/sfu-1", "room/topology/room-abc").
    pub key: String,
    /// Serialized value (protobuf bytes).
    pub value: Vec<u8>,
    /// Monotonically increasing version (per key, per origin).
    pub version: u64,
    /// Unix epoch milliseconds when this entry was last updated.
    /// Used as a tie-breaker when `version` is equal on two peers.
    pub updated_at_unix_ms: i64,
    /// Node that originally published this entry.
    pub origin: NodeId,
    /// Process-local expiry time.  Not transmitted on the wire;
    /// reconstructed from remaining TTL on receipt.
    expires_at: Instant,
}

impl GossipEntry {
    /// Create a new gossip entry expiring after `ttl`.
    pub fn new(
        key:               String,
        value:             Vec<u8>,
        version:           u64,
        updated_at_unix_ms: i64,
        origin:            NodeId,
        ttl:               Duration,
    ) -> Self {
        Self {
            key,
            value,
            version,
            updated_at_unix_ms,
            origin,
            expires_at: Instant::now() + ttl,
        }
    }

    /// Reconstruct a received gossip entry whose TTL is expressed as
    /// "milliseconds of TTL remaining when the message was sent".
    ///
    /// Callers should clamp `remaining_ttl_ms` to 0 if negative.
    pub fn with_remaining_ttl_ms(
        key:                String,
        value:              Vec<u8>,
        version:            u64,
        updated_at_unix_ms: i64,
        origin:             NodeId,
        remaining_ttl_ms:   u64,
    ) -> Self {
        let ttl = Duration::from_millis(remaining_ttl_ms);
        Self::new(key, value, version, updated_at_unix_ms, origin, ttl)
    }

    /// Check if this entry has expired.
    pub fn is_expired(&self) -> bool {
        Instant::now() >= self.expires_at
    }

    /// Remaining TTL in milliseconds (0 if already expired).
    /// Serialize this value on the wire instead of `expires_at`.
    pub fn remaining_ttl_ms(&self) -> u64 {
        self.expires_at
            .checked_duration_since(Instant::now())
            .unwrap_or(Duration::ZERO)
            .as_millis() as u64
    }

    /// Returns true if this entry should replace `other` in the cache.
    ///
    /// - Higher version wins.
    /// - Equal version: higher `updated_at_unix_ms` wins (wall-clock tie-break).
    pub fn supersedes(&self, other: &GossipEntry) -> bool {
        if self.key != other.key {
            return false;
        }
        match self.version.cmp(&other.version) {
            std::cmp::Ordering::Greater => true,
            std::cmp::Ordering::Less    => false,
            std::cmp::Ordering::Equal   => self.updated_at_unix_ms > other.updated_at_unix_ms,
        }
    }
}
