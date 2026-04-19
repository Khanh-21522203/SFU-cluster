//! Local gossip cache with TTL-based expiry.
//!
//! Provides < 1 ms reads for all hot tier data. Updated by incoming
//! gossip messages and push-on-change events from the Raft state machine.
//!
//! See `docs/control-plane/state-store.md § Gossip Cache`.

use crate::state::gossip::entry::GossipEntry;
use crate::types::*;
use std::collections::HashMap;
use std::sync::RwLock;
use std::time::{Duration, Instant};

/// TTL constants matching the documentation.
pub mod ttl {
    use std::time::Duration;

    pub const NODE_CAPACITY:        Duration = Duration::from_secs(5);
    pub const NODE_HEALTH:          Duration = Duration::from_secs(5);
    pub const ROOM_TOPOLOGY:        Duration = Duration::from_secs(30);
    pub const RELAY_GRAPH:          Duration = Duration::from_secs(15);
    pub const SUBSCRIPTION_VERSION: Duration = Duration::from_secs(10);
}

/// Local gossip cache — the hot tier read surface.
///
/// All reads are O(1) from the local `HashMap`. Writes upsert with
/// last-write-wins version semantics. A background GC task (`gc_expired`)
/// removes stale entries every 10 s.
pub struct GossipCache {
    entries: RwLock<HashMap<String, GossipEntry>>,
}

impl GossipCache {
    pub fn new() -> Self {
        Self {
            entries: RwLock::new(HashMap::new()),
        }
    }

    // -----------------------------------------------------------------------
    // Writes
    // -----------------------------------------------------------------------

    /// Insert or update a gossip entry using last-write-wins version semantics.
    ///
    /// Higher `version` always wins. When equal, higher `updated_at_unix_ms`
    /// wins. Expired entries are replaced unconditionally.
    pub fn upsert(&self, entry: GossipEntry) {
        let mut map = self.entries.write().expect("gossip cache write lock poisoned");
        let should_insert = match map.get(&entry.key) {
            None => true,
            Some(existing) => existing.is_expired() || entry.supersedes(existing),
        };
        if should_insert {
            map.insert(entry.key.clone(), entry);
        }
    }

    /// Publish a new local entry under `key` with the given `value` and `ttl`.
    ///
    /// Version is auto-incremented atomically under the write lock — no TOCTOU
    /// gap between reading the current version and inserting the new entry.
    pub fn publish(&self, key: &str, value: Vec<u8>, origin: NodeId, ttl: Duration) {
        let updated_at_unix_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;

        // Single write-lock acquisition — version increment and insert are atomic.
        let mut map = self.entries.write().expect("gossip cache write lock poisoned");
        let next_version = map.get(key).map(|e| e.version + 1).unwrap_or(1);
        let entry = GossipEntry::new(
            key.to_string(),
            value,
            next_version,
            updated_at_unix_ms,
            origin,
            ttl,
        );
        map.insert(key.to_string(), entry);
    }

    // -----------------------------------------------------------------------
    // Reads
    // -----------------------------------------------------------------------

    /// Read a gossip entry by exact key.
    ///
    /// Returns `None` if the entry is missing or has expired.
    pub fn get(&self, key: &str) -> Option<GossipEntry> {
        let map = self.entries.read().expect("gossip cache read lock poisoned");
        map.get(key).and_then(|entry| {
            if entry.is_expired() { None } else { Some(entry.clone()) }
        })
    }

    /// Read a room topology snapshot from the hot tier.
    ///
    /// Returns `None` if the entry is missing or expired — caller should fall
    /// back to a linearizable Raft read and repopulate the cache.
    ///
    /// # Deserialization
    /// The raw bytes are a serialized protobuf `RoomTopology` message.
    /// Full deserialization is wired in the proto conversion layer (TODO).
    pub fn get_room_topology(&self, room_id: &RoomId) -> Option<GossipEntry> {
        let key = format!("room/topology/{}", room_id.0);
        self.get(&key)
    }

    /// Read a node's capacity snapshot from the hot tier.
    ///
    /// Returns `None` if the entry is missing or expired.
    ///
    /// # Deserialization
    /// TODO: deserialize `entry.value` (protobuf `NodeCapacity`) into the
    /// `NodeCapacity` domain struct once the proto module is wired.
    pub fn get_node_capacity(&self, node_id: &NodeId) -> Option<NodeCapacity> {
        let key = format!("node/capacity/{}", node_id.0);
        let _entry = self.get(&key)?;
        // TODO: proto::NodeCapacity::decode(&mut _entry.value.as_slice())
        //       .ok().and_then(|p| p.try_into().ok())
        None
    }

    /// Assemble a full `ClusterSnapshot` from all non-expired node capacity entries.
    ///
    /// This snapshot is passed to the Policy Executor for placement scoring.
    ///
    /// # Deserialization
    /// TODO: deserialize each capacity entry once proto module is wired.
    pub fn get_cluster_snapshot(&self) -> ClusterSnapshot {
        let map = self.entries.read().expect("gossip cache read lock poisoned");
        let nodes: Vec<NodeCapacity> = map
            .iter()
            .filter(|(k, _)| k.starts_with("node/capacity/"))
            .filter(|(_, v)| !v.is_expired())
            .filter_map(|(_, _v)| {
                // TODO: proto::NodeCapacity::decode(&mut _v.value.as_slice())
                //       .ok().and_then(|p| p.try_into().ok())
                None
            })
            .collect();
        ClusterSnapshot { nodes }
    }

    // -----------------------------------------------------------------------
    // Maintenance
    // -----------------------------------------------------------------------

    /// Remove all expired entries. Intended to run as a background task every 10 s.
    ///
    /// Returns the number of entries removed.
    pub fn gc_expired(&self) -> usize {
        let mut map = self.entries.write().expect("gossip cache write lock poisoned");
        let before = map.len();
        map.retain(|_, entry| !entry.is_expired());
        before - map.len()
    }
}

impl Default for GossipCache {
    fn default() -> Self {
        Self::new()
    }
}
