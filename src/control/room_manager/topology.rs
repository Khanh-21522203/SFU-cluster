//! Multi-node topology tracking for rooms.
//!
//! Maintains an in-memory view of which participants are on which nodes
//! for each room. The Room Manager updates this view after every Raft commit
//! event and uses it to detect topology changes that require a Subscription
//! Engine recompute.
//!
//! See `docs/control-plane/room-manager.md § Multi-Node Room Topology`.

use crate::types::*;
use std::collections::HashMap;
use std::sync::RwLock;

// ---------------------------------------------------------------------------
// TopologyTracker
// ---------------------------------------------------------------------------

/// In-memory cache of room topologies, updated on every Raft commit that
/// affects room placement.
///
/// This is the Room Manager's local view — it is derived from the committed
/// Raft log and is always consistent with it. The gossip hot tier holds a
/// propagated copy for other readers.
pub struct TopologyTracker {
    /// `room_id → RoomTopology`
    topologies: RwLock<HashMap<RoomId, RoomTopology>>,
}

impl TopologyTracker {
    pub fn new() -> Self {
        Self {
            topologies: RwLock::new(HashMap::new()),
        }
    }

    /// Insert or replace the topology for a room.
    ///
    /// Called when the Raft state machine commits a `PlaceParticipant`,
    /// `EvictParticipant`, or related command.
    pub fn upsert(&self, topology: RoomTopology) {
        let mut map = self.topologies.write().expect("topology lock poisoned");
        map.insert(topology.room_id.clone(), topology);
    }

    /// Remove the topology entry for a destroyed room.
    pub fn remove(&self, room_id: &RoomId) {
        let mut map = self.topologies.write().expect("topology lock poisoned");
        map.remove(room_id);
    }

    /// Read the current topology for a room.
    ///
    /// Returns `None` if the room has not been seen yet (no committed
    /// placement for this room exists locally).
    pub fn get(&self, room_id: &RoomId) -> Option<RoomTopology> {
        let map = self.topologies.read().expect("topology lock poisoned");
        map.get(room_id).cloned()
    }

    /// Return the set of nodes that currently host participants in a room.
    pub fn nodes_for_room(&self, room_id: &RoomId) -> Vec<NodeId> {
        let map = self.topologies.read().expect("topology lock poisoned");
        map.get(room_id)
            .map(|t| t.node_groups.keys().cloned().collect())
            .unwrap_or_default()
    }

    /// Return all room IDs known to this tracker.
    pub fn all_rooms(&self) -> Vec<RoomId> {
        let map = self.topologies.read().expect("topology lock poisoned");
        map.keys().cloned().collect()
    }

    /// Return all rooms that have at least one participant on `node_id`.
    pub fn rooms_on_node(&self, node_id: &NodeId) -> Vec<RoomId> {
        let map = self.topologies.read().expect("topology lock poisoned");
        map.values()
            .filter(|t| t.node_groups.contains_key(node_id))
            .map(|t| t.room_id.clone())
            .collect()
    }
}

impl Default for TopologyTracker {
    fn default() -> Self {
        Self::new()
    }
}

// ---------------------------------------------------------------------------
// Topology diff
// ---------------------------------------------------------------------------

/// Describes how a room topology changed after a Raft commit.
#[derive(Debug, Clone)]
pub struct TopologyDiff {
    pub room_id:       RoomId,
    /// Peers that joined (or moved to a new node).
    pub added_peers:   Vec<(PeerId, NodeId)>,
    /// Peers that left the room.
    pub removed_peers: Vec<PeerId>,
    /// Old and new topology versions.
    pub old_version:   u64,
    pub new_version:   u64,
}

/// Compute the diff between two topology versions for the same room.
pub fn compute_topology_diff(
    old: Option<&RoomTopology>,
    new: &RoomTopology,
) -> TopologyDiff {
    let old_peers: HashMap<&PeerId, &NodeId> = old
        .map(|t| t.participants.iter().map(|(p, s)| (p, &s.node)).collect())
        .unwrap_or_default();

    let new_peers: HashMap<&PeerId, &NodeId> = new
        .participants
        .iter()
        .map(|(p, s)| (p, &s.node))
        .collect();

    let added_peers = new_peers
        .iter()
        .filter(|(p, _)| !old_peers.contains_key(*p))
        .map(|(p, n)| ((*p).clone(), (*n).clone()))
        .collect();

    let removed_peers = old_peers
        .keys()
        .filter(|p| !new_peers.contains_key(*p))
        .map(|p| (*p).clone())
        .collect();

    TopologyDiff {
        room_id:       new.room_id.clone(),
        added_peers,
        removed_peers,
        old_version:   old.map(|t| t.version).unwrap_or(0),
        new_version:   new.version,
    }
}
