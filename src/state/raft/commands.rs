//! Raft commands — all linearizable write operations.
//!
//! Each variant maps to one type of write to the Raft log.
//! The state machine applies these deterministically.
//!
//! See `docs/control-plane/state-store.md § RaftCommand`.

use crate::types::{RoomId, PeerId, NodeId, RoomConfig};
use std::net::SocketAddr;

/// All write operations to the Raft strong tier.
///
/// Applied deterministically to the `RaftStateMachine` on all Raft nodes.
#[derive(Debug, Clone)]
pub enum RaftCommand {
    /// Assign a participant to a specific SFU node.
    PlaceParticipant {
        room_id: RoomId,
        peer_id: PeerId,
        node_id: NodeId,
        version: u64,
    },

    /// Remove a participant from a room.
    EvictParticipant {
        room_id: RoomId,
        peer_id: PeerId,
    },

    /// Register a new SFU node in the cluster.
    RegisterNode {
        node_id:        NodeId,
        advertise_addr: SocketAddr,
        region:         String,
        data_center:    String,
    },

    /// Deregister an SFU node from the cluster.
    DeregisterNode {
        node_id: NodeId,
    },

    /// Record a node failure (written by the Node Health Monitor).
    DeclareNodeFailed {
        node_id:        NodeId,
        detected_at_ms: i64,
        rooms_affected: Vec<RoomId>,
    },

    /// Create a new room with the given configuration.
    CreateRoom {
        room_id: RoomId,
        config:  RoomConfig,
    },

    /// Destroy a room and all its state.
    DestroyRoom {
        room_id: RoomId,
    },
}

// TODO: Implement serde::Serialize / serde::Deserialize for Raft log storage
// TODO: Implement to_bytes() / from_bytes() for log entry encoding
// TODO: Consider adding a command version field for future schema evolution
