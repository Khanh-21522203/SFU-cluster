//! Local gossip cache with TTL-based expiry.
//!
//! Provides < 1 ms reads for all hot tier data. Updated by incoming
//! gossip messages and push-on-change events from the Raft state machine.
//!
//! See `docs/control-plane/state-store.md # Gossip Cache`.

use crate::rpc::policy_proto;
use crate::state::gossip::entry::GossipEntry;
use crate::types::*;
use prost::Message;
use std::collections::HashMap;
use std::sync::RwLock;
use std::time::Duration;

/// TTL constants matching the documentation.
pub mod ttl {
    use std::time::Duration;

    pub const NODE_CAPACITY:        Duration = Duration::from_secs(5);
    pub const NODE_HEALTH:          Duration = Duration::from_secs(5);
    pub const ROOM_TOPOLOGY:        Duration = Duration::from_secs(30);
    pub const RELAY_GRAPH:          Duration = Duration::from_secs(15);
    pub const SUBSCRIPTION_VERSION: Duration = Duration::from_secs(10);
}

/// Local gossip cache -- the hot tier read surface.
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
    /// Version is auto-incremented atomically under the write lock -- no TOCTOU
    /// gap between reading the current version and inserting the new entry.
    pub fn publish(&self, key: &str, value: Vec<u8>, origin: NodeId, ttl: Duration) {
        let updated_at_unix_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;

        // Single write-lock acquisition -- version increment and insert are atomic.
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
    // Domain-level publish helpers
    // -----------------------------------------------------------------------

    /// Publish a `NodeCapacity` snapshot to the local cache and begin
    /// SWIM piggyback dissemination.
    ///
    /// Values are encoded with prost (protobuf binary) using the
    /// `policy_proto::NodeCapacity` wire format — compact, allocation-free
    /// on the decode path, and schema-versioned via field numbers.
    ///
    /// # Errors
    /// Returns `SfuError::Internal` if protobuf encoding fails (should never
    /// happen for well-formed domain values).
    pub fn publish_node_capacity(
        &self,
        origin: NodeId,
        cap: &NodeCapacity,
    ) -> SfuResult<()> {
        let key = format!("node/capacity/{}", cap.node_id.0);
        let proto_cap = domain_capacity_to_proto(cap);
        let bytes = proto_cap.encode_to_vec();
        self.publish(&key, bytes, origin, ttl::NODE_CAPACITY);
        Ok(())
    }

    /// Publish a `RoomTopologySnapshot` to the local cache and begin
    /// SWIM piggyback dissemination.
    ///
    /// # Errors
    /// Returns `SfuError::Internal` if JSON encoding fails.
    pub fn publish_room_topology(
        &self,
        origin: NodeId,
        snap: &RoomTopologySnapshot,
    ) -> SfuResult<()> {
        let key = format!("room/topology/{}", snap.room_id.0);
        // TODO: replace with proto::RoomTopology::encode(snap)
        let bytes = serde_json::to_vec(snap).map_err(|e| {
            SfuError::Internal(format!("RoomTopologySnapshot JSON encode failed: {}", e))
        })?;
        self.publish(&key, bytes, origin, ttl::ROOM_TOPOLOGY);
        Ok(())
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
    /// Returns `None` if the entry is missing or expired -- caller should
    /// fall back to a linearizable Raft read and repopulate the cache.
    ///
    /// Call `RoomTopology::from(snap)` to convert back to a full domain type
    /// including reconstructed `Instant` timestamps.
    ///
    /// # Serialisation
    /// JSON-encoded `RoomTopologySnapshot` (interim; TODO: proto decode).
    pub fn get_room_topology(&self, room_id: &RoomId) -> Option<RoomTopologySnapshot> {
        let key = format!("room/topology/{}", room_id.0);
        let entry = self.get(&key)?;
        // TODO: replace with proto::RoomTopology::decode(&mut entry.value.as_slice())
        serde_json::from_slice(&entry.value).ok()
    }

    /// Read a node's capacity snapshot from the hot tier.
    ///
    /// Returns `None` if the entry is missing or expired.
    ///
    /// # Serialisation
    /// Prost-encoded `policy_proto::NodeCapacity`.
    pub fn get_node_capacity(&self, node_id: &NodeId) -> Option<NodeCapacity> {
        let key = format!("node/capacity/{}", node_id.0);
        let entry = self.get(&key)?;
        proto_capacity_to_domain(entry.value.as_slice())
    }

    /// Assemble a full `ClusterSnapshot` from all non-expired node capacity entries.
    ///
    /// This snapshot is passed to the Policy Executor for placement scoring.
    pub fn get_cluster_snapshot(&self) -> ClusterSnapshot {
        let map = self.entries.read().expect("gossip cache read lock poisoned");
        let nodes: Vec<NodeCapacity> = map
            .iter()
            .filter(|(k, _)| k.starts_with("node/capacity/"))
            .filter(|(_, v)| !v.is_expired())
            .filter_map(|(_, v)| proto_capacity_to_domain(v.value.as_slice()))
            .collect();
        ClusterSnapshot { nodes }
    }

    // -----------------------------------------------------------------------
    // SWIM piggyback support
    // -----------------------------------------------------------------------

    /// Return a snapshot of all non-expired entries for SWIM piggyback.
    ///
    /// Called by `SwimDaemon` when assembling outgoing `Ping`/`Ack` messages.
    /// Returns a value copy so the caller holds no lock.
    pub fn entries_snapshot(&self) -> Vec<GossipEntry> {
        let map = self.entries.read().expect("gossip cache read lock poisoned");
        map.values().filter(|e| !e.is_expired()).cloned().collect()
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

// ---------------------------------------------------------------------------
// Proto ↔ domain conversion helpers (private to this module)
// ---------------------------------------------------------------------------

fn domain_capacity_to_proto(n: &NodeCapacity) -> policy_proto::NodeCapacity {
    policy_proto::NodeCapacity {
        node_id:               n.node_id.0.clone(),
        region:                n.region.clone(),
        data_center:           n.data_center.clone(),
        cpu_load_pct:          n.cpu_load_pct,
        active_streams:        n.active_streams,
        egress_bandwidth_gbps: n.egress_bandwidth_gbps,
        active_rooms:          n.active_rooms,
        active_peers:          n.active_peers,
        health: match n.health {
            NodeHealth::Alive   => policy_proto::NodeHealth::Alive   as i32,
            NodeHealth::Suspect => policy_proto::NodeHealth::Suspect as i32,
            NodeHealth::Dead    => policy_proto::NodeHealth::Dead    as i32,
        },
        estimated_rtt_ms: 0.0,
    }
}

fn proto_capacity_to_domain(bytes: &[u8]) -> Option<NodeCapacity> {
    let p = policy_proto::NodeCapacity::decode(bytes).ok()?;
    Some(NodeCapacity {
        node_id:               NodeId(p.node_id),
        region:                p.region,
        data_center:           p.data_center,
        cpu_load_pct:          p.cpu_load_pct,
        active_streams:        p.active_streams,
        egress_bandwidth_gbps: p.egress_bandwidth_gbps,
        active_rooms:          p.active_rooms,
        active_peers:          p.active_peers,
        health: match p.health {
            x if x == policy_proto::NodeHealth::Suspect as i32 => NodeHealth::Suspect,
            x if x == policy_proto::NodeHealth::Dead    as i32 => NodeHealth::Dead,
            _                                                   => NodeHealth::Alive,
        },
        reported_at_unix_ms: 0,
    })
}
