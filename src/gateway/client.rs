//! Gateway Control gRPC client wrapper.
//!
//! Used by the Migration Coordinator (phase 3) and the Node Health Monitor
//! to push ICE restart signals and peer events to the Signal Gateway.

use crate::rpc::signaling_proto::{
    gateway_control_client::GatewayControlClient,
    BulkIceRestartRequest, GatewayAck, IceRestartRequest,
    PeerIceRestartEntry, PeerJoinedEvent, PeerLeftEvent, TrackDescriptor,
};
use crate::types::{PeerId, RoomId, SfuError, SfuResult, TrackId};
use tonic::transport::Channel;

/// Full ICE restart payload for one peer in a bulk recovery batch.
#[derive(Debug, Clone)]
pub struct IceRestartSignal {
    pub peer_id:        PeerId,
    pub target_node_id: String,
    pub ice_ufrag:      String,
    pub ice_pwd:        String,
    pub ice_candidates: Vec<String>,
}

// ---------------------------------------------------------------------------
// GatewayControlGrpcClient
// ---------------------------------------------------------------------------

/// Thin gRPC client wrapping the generated `GatewayControlClient<Channel>`.
///
/// Cheaply cloneable — the inner tonic `Channel` is `Arc`-backed.
#[derive(Clone)]
pub struct GatewayControlGrpcClient {
    inner: GatewayControlClient<Channel>,
}

impl GatewayControlGrpcClient {
    /// Connect to the Signal Gateway's gRPC control port.
    ///
    /// # Arguments
    /// * `addr` — full URI, e.g. `"http://127.0.0.1:6060"`
    pub async fn connect(addr: &str) -> SfuResult<Self> {
        let channel = Channel::from_shared(addr.to_string())
            .map_err(|e| SfuError::Internal(format!("invalid gateway addr {addr}: {e}")))?
            .connect()
            .await
            .map_err(|e| SfuError::Internal(format!("gateway gRPC connect to {addr}: {e}")))?;

        Ok(Self { inner: GatewayControlClient::new(channel) })
    }

    /// Connect lazily (no TCP attempt until first RPC).
    pub fn connect_lazy(addr: &str) -> SfuResult<Self> {
        let channel = tonic::transport::Endpoint::from_shared(addr.to_string())
            .map_err(|e| SfuError::Internal(format!("invalid gateway addr {addr}: {e}")))?
            .connect_lazy();
        Ok(Self { inner: GatewayControlClient::new(channel) })
    }

    /// Signal a single peer to restart ICE to a new SFU node.
    pub async fn signal_ice_restart(
        &self,
        peer_id:        &PeerId,
        target_node_id: &str,
        ice_ufrag:      &str,
        ice_pwd:        &str,
        candidates:     Vec<String>,
    ) -> SfuResult<()> {
        let req = IceRestartRequest {
            peer_id:        peer_id.0.clone(),
            target_node_id: target_node_id.to_string(),
            ice_ufrag:      ice_ufrag.to_string(),
            ice_pwd:        ice_pwd.to_string(),
            ice_candidates: candidates,
        };
        let ack = self.inner.clone().signal_ice_restart(req).await
            .map_err(|e| SfuError::Internal(format!("SignalIceRestart RPC: {e}")))?
            .into_inner();
        check_ack(ack)
    }

    /// Signal multiple peers to restart ICE simultaneously (bulk recovery).
    pub async fn bulk_signal_ice_restart(
        &self,
        peers: Vec<IceRestartSignal>,
    ) -> SfuResult<()> {
        let entries = peers.into_iter().map(|signal| {
            PeerIceRestartEntry {
                peer_id:        signal.peer_id.0,
                target_node_id: signal.target_node_id,
                ice_ufrag:      signal.ice_ufrag,
                ice_pwd:        signal.ice_pwd,
                ice_candidates: signal.ice_candidates,
            }
        }).collect();

        let ack = self.inner.clone().bulk_signal_ice_restart(BulkIceRestartRequest { peers: entries })
            .await
            .map_err(|e| SfuError::Internal(format!("BulkSignalIceRestart RPC: {e}")))?
            .into_inner();
        check_ack(ack)
    }

    /// Push a PeerJoined event to all existing room members.
    pub async fn notify_peer_joined(
        &self,
        room_id:   &RoomId,
        peer_id:   &PeerId,
        track_ids: &[TrackId],
    ) -> SfuResult<()> {
        let tracks = track_ids.iter().map(|t| TrackDescriptor {
            track_id: t.0.clone(),
            kind:     String::new(),
            ssrc:     0,
        }).collect();
        let ack = self.inner.clone().notify_peer_joined(PeerJoinedEvent {
            room_id: room_id.0.clone(),
            peer_id: peer_id.0.clone(),
            tracks,
        }).await
        .map_err(|e| SfuError::Internal(format!("NotifyPeerJoined RPC: {e}")))?
        .into_inner();
        check_ack(ack)
    }

    /// Push a PeerLeft event to all remaining room members.
    pub async fn notify_peer_left(&self, room_id: &RoomId, peer_id: &PeerId) -> SfuResult<()> {
        let ack = self.inner.clone().notify_peer_left(PeerLeftEvent {
            room_id: room_id.0.clone(),
            peer_id: peer_id.0.clone(),
        }).await
        .map_err(|e| SfuError::Internal(format!("NotifyPeerLeft RPC: {e}")))?
        .into_inner();
        check_ack(ack)
    }
}

// ---------------------------------------------------------------------------
// Helper
// ---------------------------------------------------------------------------

fn check_ack(ack: GatewayAck) -> SfuResult<()> {
    if ack.ok {
        Ok(())
    } else {
        Err(SfuError::Internal(format!("gateway nack: {}", ack.error_detail)))
    }
}
