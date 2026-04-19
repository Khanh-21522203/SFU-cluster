//! Raft state machine — the authoritative view of cluster placement state.
//!
//! Applied deterministically by the `openraft` framework when Raft log entries
//! are committed. All Raft nodes applying the same log sequence arrive at
//! the same state.
//!
//! See `docs/control-plane/state-store.md § State Machine`.

use crate::state::raft::commands::RaftCommand;
use crate::types::*;
use std::collections::HashMap;
use tokio::sync::broadcast;

/// Event emitted after a Raft command is applied.
///
/// The Subscription Engine subscribes to this channel and uses the
/// committed topology to trigger recomputation — zero propagation delay.
#[derive(Debug, Clone)]
pub struct RaftCommitEvent {
    /// The command that was applied.
    pub command:  RaftCommand,
    /// Log index (monotonically increasing).
    pub version:  u64,
    /// Updated room topology (populated for room-affecting commands).
    pub topology: Option<RoomTopology>,
}

/// Room placement record maintained by the Raft state machine.
#[derive(Debug, Clone)]
pub struct RoomPlacement {
    pub room_id:      RoomId,
    pub config:       RoomConfig,
    pub participants: Vec<ParticipantPlacement>,
    pub version:      u64,
}

/// Per-participant placement record.
#[derive(Debug, Clone)]
pub struct ParticipantPlacement {
    pub peer_id: PeerId,
    pub node_id: NodeId,
    pub state:   PeerState,
}

/// Node failure record (persisted for audit).
#[derive(Debug, Clone)]
pub struct NodeFailureRecord {
    pub node_id:        NodeId,
    pub detected_at_ms: i64,
    pub rooms_affected: Vec<RoomId>,
}

/// In-memory state machine applied by the Raft log.
///
/// This is the single source of truth for placement state.
pub struct RaftStateMachine {
    /// room_id → placement records
    rooms:     HashMap<RoomId, RoomPlacement>,
    /// node_id → registration
    nodes:     HashMap<NodeId, NodeRegistration>,
    /// node_id → failure record (most recent)
    failures:  HashMap<NodeId, NodeFailureRecord>,
    /// Broadcast channel for commit events.
    commit_tx: broadcast::Sender<RaftCommitEvent>,
}

impl RaftStateMachine {
    pub fn new() -> Self {
        let (commit_tx, _) = broadcast::channel(1024);
        Self {
            rooms:     HashMap::new(),
            nodes:     HashMap::new(),
            failures:  HashMap::new(),
            commit_tx,
        }
    }

    /// Apply a committed Raft command to the state machine.
    ///
    /// **MUST be deterministic** — no RNG, no system clock, no I/O.
    pub fn apply(&mut self, cmd: RaftCommand, log_index: u64) -> RaftCommitEvent {
        let topology = match &cmd {
            RaftCommand::CreateRoom { room_id, config } => {
                self.rooms.insert(room_id.clone(), RoomPlacement {
                    room_id:      room_id.clone(),
                    config:       config.clone(),
                    participants: Vec::new(),
                    version:      log_index,
                });
                None // No topology yet (empty room)
            }
            RaftCommand::DestroyRoom { room_id } => {
                self.rooms.remove(room_id);
                None
            }
            RaftCommand::PlaceParticipant { room_id, peer_id, node_id, .. } => {
                if let Some(room) = self.rooms.get_mut(room_id) {
                    room.participants.push(ParticipantPlacement {
                        peer_id: peer_id.clone(),
                        node_id: node_id.clone(),
                        state:   PeerState::Connecting,
                    });
                    room.version = log_index;
                    // TODO: Build RoomTopology from updated room state
                }
                None // TODO: Return Some(topology)
            }
            RaftCommand::EvictParticipant { room_id, peer_id } => {
                if let Some(room) = self.rooms.get_mut(room_id) {
                    room.participants.retain(|p| &p.peer_id != peer_id);
                    room.version = log_index;
                }
                None // TODO: Return Some(topology)
            }
            RaftCommand::RegisterNode { node_id, advertise_addr, region, data_center } => {
                self.nodes.insert(node_id.clone(), NodeRegistration {
                    node_id:        node_id.clone(),
                    advertise_addr: *advertise_addr,
                    region:         region.clone(),
                    data_center:    data_center.clone(),
                });
                None
            }
            RaftCommand::DeregisterNode { node_id } => {
                self.nodes.remove(node_id);
                None
            }
            RaftCommand::DeclareNodeFailed { node_id, detected_at_ms, rooms_affected } => {
                self.failures.insert(node_id.clone(), NodeFailureRecord {
                    node_id:        node_id.clone(),
                    detected_at_ms: *detected_at_ms,
                    rooms_affected: rooms_affected.clone(),
                });
                None
            }
        };

        let event = RaftCommitEvent {
            command:  cmd,
            version:  log_index,
            topology,
        };

        // Broadcast to subscribers (Subscription Engine, etc.)
        // Ignore send errors (no active receivers = no-op).
        let _ = self.commit_tx.send(event.clone());

        event
    }

    /// Get the commit event broadcast sender (for creating subscribers).
    pub fn commit_sender(&self) -> &broadcast::Sender<RaftCommitEvent> {
        &self.commit_tx
    }

    /// Read room placement from the state machine.
    pub fn get_room(&self, room_id: &RoomId) -> Option<&RoomPlacement> {
        self.rooms.get(room_id)
    }

    /// Get all rooms hosted on a specific node.
    pub fn rooms_on_node(&self, node_id: &NodeId) -> Vec<RoomId> {
        self.rooms.iter()
            .filter(|(_, room)| {
                room.participants.iter().any(|p| &p.node_id == node_id)
            })
            .map(|(id, _)| id.clone())
            .collect()
    }
}

impl Default for RaftStateMachine {
    fn default() -> Self {
        Self::new()
    }
}

// TODO: Implement openraft::StateMachine trait
// TODO: Implement snapshot/restore for Raft state
// TODO: Implement log storage (disk-backed for durability)
// TODO: Propagate state changes to gossip hot tier
