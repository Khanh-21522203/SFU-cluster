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

/// TTL constants from documentation.
pub mod ttl {
    use std::time::Duration;

    pub const NODE_CAPACITY:        Duration = Duration::from_secs(5);
    pub const NODE_HEALTH:          Duration = Duration::from_secs(5);
    pub const ROOM_TOPOLOGY:        Duration = Duration::from_secs(30);
    pub const RELAY_GRAPH:          Duration = Duration::from_secs(15);
    pub const SUBSCRIPTION_VERSION: Duration = Duration::from_secs(10);
}

/// Local gossip cache — the hot tier read surface.
pub struct GossipCache {
    entries: RwLock<HashMap<String, GossipEntry>>,
}

impl GossipCache {
    pub fn new() -> Self {
        Self {
            entries: RwLock::new(HashMap::new()),
        }
    }

    /// Insert or update a gossip entry. Higher version wins.
    pub fn upsert(&self, entry: GossipEntry) {
        let mut map = self.entries.write().expect("gossip cache write lock poisoned");
        let dominated = map.get(&entry.key)
            .map(|existing| entry.supersedes(existing))
            .unwrap_or(true);
        if dominated {
            map.insert(entry.key.clone(), entry);
        }
    }

    /// Read a gossip entry by key. Returns None if expired or missing.
    pub fn get(&self, key: &str) -> Option<GossipEntry> {
        let map = self.entries.read().expect("gossip cache read lock poisoned");
        map.get(key).and_then(|entry| {
            if entry.is_expired() { None } else { Some(entry.clone()) }
        })
    }

    /// Convenience: get a node's capacity from the hot tier.
    pub fn get_node_capacity(&self, node_id: &NodeId) -> Option<NodeCapacity> {
        let _key = format!("node/capacity/{}", node_id.0);
        // TODO: get(key) → deserialize protobuf → convert to NodeCapacity
        None
    }

    /// Assemble a full ClusterSnapshot from all node capacity entries.
    pub fn get_cluster_snapshot(&self) -> ClusterSnapshot {
        let map = self.entries.read().expect("gossip cache read lock poisoned");
        let nodes: Vec<NodeCapacity> = map.iter()
            .filter(|(k, _)| k.starts_with("node/capacity/"))
            .filter(|(_, v)| !v.is_expired())
            .filter_map(|(_, _v)| {
                // TODO: Deserialize v.value → NodeCapacity
                None
            })
            .collect();
        ClusterSnapshot { nodes }
    }

    /// Publish a new gossip entry with the given TTL.
    pub fn publish(&self, key: &str, value: Vec<u8>, origin: NodeId, ttl: Duration) {
        let entry = GossipEntry {
            key:        key.to_string(),
            value,
            version:    self.next_version(key),
            expires_at: Instant::now() + ttl,
            origin,
        };
        self.upsert(entry);
    }

    /// Get next version for a key (current + 1, or 1 if new).
    fn next_version(&self, key: &str) -> u64 {
        let map = self.entries.read().expect("gossip cache read lock poisoned");
        map.get(key).map(|e| e.version + 1).unwrap_or(1)
    }

    /// Background GC: remove expired entries. Called every 10 s.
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
