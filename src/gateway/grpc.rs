//! GatewayControl gRPC server — Room Manager → Signal Gateway signaling.
//!
//! The Control Plane calls these RPCs to push events to connected WebRTC clients
//! without knowing which WebSocket session they are on.  The gateway translates
//! each RPC into a `ServerMessage` sent over the appropriate long-lived
//! WebSocket connection.
//!
//! # Thread safety
//! `SessionRegistry` is backed by `DashMap` — all operations here are lock-free
//! and the tonic handlers are `&self` (shared reference, no async locking).
//!
//! # Acknowledgement semantics
//! `GatewayAck::ok = false` is returned when:
//! - The target peer is unknown (already disconnected).
//! - The session channel is full (client too slow).
//! `ok = false` is **informational** — the caller should not retry indefinitely
//! since the client has likely already moved on.

use std::sync::Arc;
use tonic::{Request, Response, Status};

use crate::gateway::notify::{ServerMessage, SessionRegistry};
use crate::rpc::signaling_proto::{
    gateway_control_server::GatewayControl,
    BulkIceRestartRequest, GatewayAck, IceCandidateDelivery, IceRestartRequest,
    PeerJoinedEvent, PeerLeftEvent,
};
use crate::types::{PeerId, RoomId, TrackId};

// ---------------------------------------------------------------------------
// GatewayControlService
// ---------------------------------------------------------------------------

/// tonic service implementation for the `GatewayControl` gRPC interface.
pub struct GatewayControlService {
    registry: Arc<SessionRegistry>,
}

impl GatewayControlService {
    pub fn new(registry: Arc<SessionRegistry>) -> Self {
        Self { registry }
    }

    fn ack(ok: bool, detail: impl Into<String>) -> GatewayAck {
        GatewayAck { ok, error_detail: if ok { String::new() } else { detail.into() } }
    }
}

// ---------------------------------------------------------------------------
// tonic service trait implementation
// ---------------------------------------------------------------------------

#[tonic::async_trait]
impl GatewayControl for GatewayControlService {
    /// Signal a single peer to restart ICE onto a new SFU node.
    async fn signal_ice_restart(
        &self,
        request: Request<IceRestartRequest>,
    ) -> Result<Response<GatewayAck>, Status> {
        let req = request.into_inner();
        let peer_id = PeerId(req.peer_id.clone());

        let msg = ServerMessage::IceRestart {
            target_node_id: req.target_node_id.clone(),
            ice_ufrag:      req.ice_ufrag.clone(),
            ice_pwd:        req.ice_pwd.clone(),
            ice_candidates: req.ice_candidates.clone(),
        };

        let sent = self.registry.send(&peer_id, msg);
        if sent {
            tracing::info!(peer_id = %req.peer_id, target_node = %req.target_node_id,
                "gateway_control: ICE restart signaled");
        } else {
            tracing::warn!(peer_id = %req.peer_id,
                "gateway_control: peer not found for ICE restart (already disconnected?)");
        }

        Ok(Response::new(Self::ack(sent, format!("peer {} not in registry", req.peer_id))))
    }

    /// Signal multiple peers to restart ICE simultaneously (node failure recovery).
    async fn bulk_signal_ice_restart(
        &self,
        request: Request<BulkIceRestartRequest>,
    ) -> Result<Response<GatewayAck>, Status> {
        let req = request.into_inner();
        let mut ok_count  = 0u32;
        let mut err_count = 0u32;

        for entry in &req.peers {
            let peer_id = PeerId(entry.peer_id.clone());
            let msg = ServerMessage::IceRestart {
                target_node_id: entry.target_node_id.clone(),
                ice_ufrag:      entry.ice_ufrag.clone(),
                ice_pwd:        entry.ice_pwd.clone(),
                ice_candidates: entry.ice_candidates.clone(),
            };
            if self.registry.send(&peer_id, msg) {
                ok_count += 1;
            } else {
                err_count += 1;
                tracing::warn!(peer_id = %entry.peer_id,
                    "gateway_control: bulk ICE restart — peer not in registry");
            }
        }

        tracing::info!(ok = ok_count, missed = err_count, "gateway_control: bulk ICE restart complete");
        let ok = err_count == 0;
        Ok(Response::new(Self::ack(ok, format!("{err_count} peers not found"))))
    }

    /// Fan out PeerJoined notification to all room members except the joiner.
    async fn notify_peer_joined(
        &self,
        request: Request<PeerJoinedEvent>,
    ) -> Result<Response<GatewayAck>, Status> {
        let req      = request.into_inner();
        let room_id  = RoomId(req.room_id);
        let peer_id  = PeerId(req.peer_id);
        let track_ids: Vec<TrackId> = req.tracks.iter()
            .map(|t| TrackId(t.track_id.clone()))
            .collect();

        self.registry.fan_out_peer_joined(&room_id, &peer_id, &track_ids);
        tracing::debug!(%room_id, %peer_id, "gateway_control: PeerJoined fanned out");
        Ok(Response::new(Self::ack(true, "")))
    }

    /// Fan out PeerLeft notification to all remaining room members.
    async fn notify_peer_left(
        &self,
        request: Request<PeerLeftEvent>,
    ) -> Result<Response<GatewayAck>, Status> {
        let req     = request.into_inner();
        let room_id = RoomId(req.room_id);
        let peer_id = PeerId(req.peer_id);

        self.registry.fan_out_peer_left(&room_id, &peer_id);
        tracing::debug!(%room_id, %peer_id, "gateway_control: PeerLeft fanned out");
        Ok(Response::new(Self::ack(true, "")))
    }

    /// Deliver a trickle ICE candidate to a specific client's WebSocket.
    async fn deliver_ice_candidate(
        &self,
        request: Request<IceCandidateDelivery>,
    ) -> Result<Response<GatewayAck>, Status> {
        let req     = request.into_inner();
        let peer_id = PeerId(req.peer_id.clone());

        let msg = ServerMessage::IceCandidate {
            candidate: req.candidate.clone(),
        };

        let sent = self.registry.send(&peer_id, msg);
        if !sent {
            tracing::warn!(peer_id = %req.peer_id,
                "gateway_control: peer not found for ICE candidate delivery");
        }
        Ok(Response::new(Self::ack(sent, format!("peer {} not in registry", req.peer_id))))
    }
}
