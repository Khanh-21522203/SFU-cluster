//! GossipEntry — the data model for gossip-disseminated state.
//!
//! Each entry has a versioned key, TTL, and origin node.
//! Conflict resolution: highest version wins (last-write-wins).
//!
//! See `docs/control-plane/state-store.md § Gossip Entry Model`.

use crate::types::NodeId;
use std::time::Instant;

/// A single gossip entry stored in the local cache and disseminated
/// to peers via the SWIM protocol's piggyback mechanism.
#[derive(Debug, Clone)]
pub struct GossipEntry {
    /// Hierarchical key (e.g., "node/capacity/sfu-1", "room/topology/room-abc").
    pub key:        String,
    /// Serialized value (protobuf or CBOR).
    pub value:      Vec<u8>,
    /// Monotonically increasing version (per key, per origin).
    pub version:    u64,
    /// Expiry time — entries past TTL are ignored on read and GC'd.
    pub expires_at: Instant,
    /// Node that originally published this entry.
    pub origin:     NodeId,
}

impl GossipEntry {
    /// Check if this entry has expired.
    pub fn is_expired(&self) -> bool {
        Instant::now() >= self.expires_at
    }

    /// Check if this entry supersedes another (higher version wins).
    pub fn supersedes(&self, other: &GossipEntry) -> bool {
        self.key == other.key && self.version > other.version
    }
}
