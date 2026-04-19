//! Raft commands — all linearizable write operations.
//!
//! Each variant maps to one type of write to the Raft log.
//! The state machine applies these deterministically.
//!
//! See `docs/control-plane/state-store.md § RaftCommand`.

use crate::types::{RoomId, PeerId, NodeId, RoomConfig};
use serde::{Serialize, Deserialize};
use std::fmt;
use std::net::SocketAddr;

/// All write operations to the Raft strong tier.
///
/// Applied deterministically to the `RaftStateMachine` on all Raft nodes.
/// Serialized as JSON into openraft log entries.
///
/// **Determinism contract:** `apply_command` must never call RNG, system
/// clock, or I/O. All timestamps that need to be stored must be included
/// in the command payload (set by the caller before writing to Raft).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum RaftCommand {
    /// Assign a participant to a specific SFU node.
    ///
    /// - `joined_at_ms`: Unix epoch millisecond the peer joined (set by
    ///   Room Manager before submitting — keeps `apply_command` deterministic).
    /// - The effective room version is the Raft log index assigned on commit.
    PlaceParticipant {
        room_id:      RoomId,
        peer_id:      PeerId,
        node_id:      NodeId,
        /// Unix ms at which the peer initiated the join (set by Room Manager).
        joined_at_ms: i64,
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
    ///
    /// - `declared_by`: The NHM instance that made the declaration.
    ///   Required for audit — multiple NHM instances may run; exactly
    ///   one wins the Raft linearizable write.
    DeclareNodeFailed {
        node_id:        NodeId,
        detected_at_ms: i64,
        declared_by:    NodeId,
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

/// Response from applying a RaftCommand. Returned to the client after commit.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RaftResponse {
    /// The Raft log index at which this command was applied.
    /// This is the authoritative room version for placement commands.
    pub log_index: u64,
    /// Outcome of the command (None = success with no payload).
    pub outcome: RaftOutcome,
}

/// Typed outcome from a Raft command application.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum RaftOutcome {
    /// Command applied successfully.
    Ok,
    /// The target room was not found in the state machine.
    /// This should not occur under correct operation — it indicates a
    /// caller bug (placing into a room before CreateRoom was committed).
    RoomNotFound(RoomId),
    /// A membership change or no-op entry (internal openraft use).
    Noop,
}

// ---------------------------------------------------------------------------
// Display impls (required by openraft::AppData / AppDataResponse)
// ---------------------------------------------------------------------------

impl fmt::Display for RaftCommand {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::PlaceParticipant { room_id, peer_id, node_id, .. } => {
                write!(f, "PlaceParticipant({} -> {} @ {})", peer_id, room_id, node_id)
            }
            Self::EvictParticipant { room_id, peer_id } => {
                write!(f, "EvictParticipant({} from {})", peer_id, room_id)
            }
            Self::RegisterNode { node_id, .. } => {
                write!(f, "RegisterNode({})", node_id)
            }
            Self::DeregisterNode { node_id } => {
                write!(f, "DeregisterNode({})", node_id)
            }
            Self::DeclareNodeFailed { node_id, declared_by, .. } => {
                write!(f, "DeclareNodeFailed({}, by={})", node_id, declared_by)
            }
            Self::CreateRoom { room_id, .. } => {
                write!(f, "CreateRoom({})", room_id)
            }
            Self::DestroyRoom { room_id } => {
                write!(f, "DestroyRoom({})", room_id)
            }
        }
    }
}

impl fmt::Display for RaftResponse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "RaftResponse(log_index={}, outcome={:?})", self.log_index, self.outcome)
    }
}
