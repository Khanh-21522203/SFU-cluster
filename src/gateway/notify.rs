//! Server → client push notifications and session registry.
//!
//! # Components
//!
//! - [`ServerMessage`] — messages the gateway pushes to a connected client.
//! - [`ClientMessage`] — messages received from a connected client (JSON).
//! - [`SessionRegistry`] — `DashMap<PeerId, Sender<ServerMessage>>` plus a
//!   room-membership index for fan-out.
//! - [`NotifyDispatcher`] — background task consuming `RoomEvent` from the
//!   Room Manager's broadcast channel and dispatching push messages.

use dashmap::DashMap;
use std::collections::HashSet;
use tokio::sync::{broadcast, mpsc};

use crate::types::{PeerId, RoomId, RoomEvent, TrackId};

// ---------------------------------------------------------------------------
// Wire types: ServerMessage & ClientMessage
// ---------------------------------------------------------------------------

/// Messages sent *from* the gateway *to* a connected client.
#[derive(Debug, Clone, serde::Serialize)]
#[serde(tag = "type", content = "data")]
pub enum ServerMessage {
    /// Authentication accepted.
    AuthOk,
    /// WebRTC answer SDP + ICE candidates for the peer session.
    JoinResponse {
        answer_sdp:     String,
        ice_candidates: Vec<String>,
    },
    /// Server-initiated ICE restart (node failure / migration).
    IceRestart {
        target_node_id: String,
        ice_ufrag:      String,
        ice_pwd:        String,
        ice_candidates: Vec<String>,
    },
    /// Trickle ICE candidate from the SFU node to the client.
    IceCandidate {
        candidate: String,
    },
    /// Another participant entered the same room.
    PeerJoined {
        peer_id:   String,
        track_ids: Vec<String>,
    },
    /// Another participant left the room.
    PeerLeft {
        peer_id: String,
    },
    /// Server-side error (rate limit, auth failure, etc.)
    Error {
        code:    u16,
        message: String,
    },
}

/// Messages sent *from* a connected client *to* the gateway.
#[derive(Debug, serde::Deserialize)]
#[serde(tag = "type", content = "data")]
pub enum ClientMessage {
    /// Authenticate the WebSocket session with a JWT.
    Authenticate { token: String },
    /// Join a room, initiating WebRTC negotiation.
    JoinRoom {
        room_id:   String,
        peer_id:   String,
        offer_sdp: String,
    },
    /// Trickle ICE candidate from the client's ICE agent.
    IceCandidate { candidate: String },
    /// Graceful leave.
    LeaveRoom,
    /// Client-driven subscription change (e.g. unsubscribe a track).
    UpdateSubscription { config: serde_json::Value },
}

// ---------------------------------------------------------------------------
// SessionRegistry
// ---------------------------------------------------------------------------

/// Thread-safe registry of active WebSocket sessions.
///
/// - `sessions` maps a `PeerId` to the mpsc sender for that connection's
///   writer task. A `send` failure means the client disconnected.
/// - `rooms` is an inverse index (`RoomId → Set<PeerId>`) used to fan out
///   `PeerJoined`/`PeerLeft` notifications to all room members efficiently.
pub struct SessionRegistry {
    sessions: DashMap<PeerId, mpsc::Sender<ServerMessage>>,
    rooms:    DashMap<RoomId, HashSet<PeerId>>,
}

impl SessionRegistry {
    pub fn new() -> Self {
        Self {
            sessions: DashMap::new(),
            rooms:    DashMap::new(),
        }
    }

    /// Register a peer's push channel, adding them to the room membership index.
    pub fn register(&self, room_id: &RoomId, peer_id: PeerId, tx: mpsc::Sender<ServerMessage>) {
        self.sessions.insert(peer_id.clone(), tx);
        self.rooms
            .entry(room_id.clone())
            .or_default()
            .insert(peer_id);
    }

    /// Unregister a peer, removing them from both the session map and room index.
    pub fn unregister(&self, room_id: &RoomId, peer_id: &PeerId) {
        self.sessions.remove(peer_id);
        if let Some(mut peers) = self.rooms.get_mut(room_id) {
            peers.remove(peer_id);
        }
    }

    /// Send a message to a specific peer. Returns `true` if the send succeeded.
    pub fn send(&self, peer_id: &PeerId, msg: ServerMessage) -> bool {
        if let Some(tx) = self.sessions.get(peer_id) {
            tx.try_send(msg).is_ok()
        } else {
            false
        }
    }

    /// Fan out `PeerJoined` to all room members *except* the joining peer.
    pub fn fan_out_peer_joined(
        &self,
        room_id:   &RoomId,
        joiner_id: &PeerId,
        track_ids: &[TrackId],
    ) {
        let track_strs: Vec<String> = track_ids.iter().map(|t| t.0.clone()).collect();
        let msg = ServerMessage::PeerJoined {
            peer_id:   joiner_id.0.clone(),
            track_ids: track_strs,
        };
        self.for_each_except(room_id, joiner_id, |tx| {
            let _ = tx.try_send(msg.clone());
        });
    }

    /// Fan out `PeerLeft` to all room members *except* the leaving peer.
    pub fn fan_out_peer_left(&self, room_id: &RoomId, leaver_id: &PeerId) {
        let msg = ServerMessage::PeerLeft { peer_id: leaver_id.0.clone() };
        self.for_each_except(room_id, leaver_id, |tx| {
            let _ = tx.try_send(msg.clone());
        });
    }

    // Helper: iterate over all room members except `excluded`, calling `f` with
    // their send channel.
    fn for_each_except(
        &self,
        room_id:  &RoomId,
        excluded: &PeerId,
        mut f:    impl FnMut(&mpsc::Sender<ServerMessage>),
    ) {
        if let Some(peers) = self.rooms.get(room_id) {
            for peer_id in peers.iter() {
                if peer_id == excluded { continue; }
                if let Some(tx) = self.sessions.get(peer_id) {
                    f(&tx);
                }
            }
        }
    }
}

impl Default for SessionRegistry {
    fn default() -> Self { Self::new() }
}

// ---------------------------------------------------------------------------
// NotifyDispatcher
// ---------------------------------------------------------------------------

/// Background task that bridges Room Manager events to connected WebSocket sessions.
///
/// Receives `RoomEvent` from `broadcast::Receiver<RoomEvent>` and dispatches
/// the appropriate `ServerMessage` to the relevant clients via `SessionRegistry`.
pub struct NotifyDispatcher {
    registry: std::sync::Arc<SessionRegistry>,
    event_rx: broadcast::Receiver<RoomEvent>,
}

impl NotifyDispatcher {
    pub fn new(
        registry: std::sync::Arc<SessionRegistry>,
        event_rx: broadcast::Receiver<RoomEvent>,
    ) -> Self {
        Self { registry, event_rx }
    }

    /// Run the dispatcher loop. Consumes `self`.
    ///
    /// This method should be spawned as a Tokio task.
    pub async fn run(mut self) {
        loop {
            match self.event_rx.recv().await {
                Ok(RoomEvent::ParticipantJoined { room_id, peer_id, track_ids }) => {
                    tracing::debug!(%room_id, %peer_id, "NotifyDispatcher: PeerJoined");
                    self.registry.fan_out_peer_joined(&room_id, &peer_id, &track_ids);
                }
                Ok(RoomEvent::ParticipantLeft { room_id, peer_id }) => {
                    tracing::debug!(%room_id, %peer_id, "NotifyDispatcher: PeerLeft");
                    self.registry.fan_out_peer_left(&room_id, &peer_id);
                }
                Ok(RoomEvent::IceRestartRequired {
                    peer_id,
                    target_node_id,
                    ice_ufrag,
                    ice_pwd,
                    ice_candidates,
                }) => {
                    tracing::info!(%peer_id, "NotifyDispatcher: IceRestart");
                    self.registry.send(&peer_id, ServerMessage::IceRestart {
                        target_node_id,
                        ice_ufrag,
                        ice_pwd,
                        ice_candidates,
                    });
                }
                Err(broadcast::error::RecvError::Lagged(n)) => {
                    tracing::warn!(
                        skipped = n,
                        "NotifyDispatcher: lagged — some events dropped"
                    );
                    // Continue — next recv will return the oldest buffered event.
                }
                Err(broadcast::error::RecvError::Closed) => {
                    tracing::info!("NotifyDispatcher: event channel closed — shutting down");
                    break;
                }
            }
        }
    }
}
