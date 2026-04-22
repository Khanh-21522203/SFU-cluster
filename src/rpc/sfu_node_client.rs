//! gRPC client for the `SfuNodeControl` service.
//!
//! Implements the `SfuNodeClient` trait from `subscription_engine::push` so the
//! Subscription Engine and Room Manager can push subscription tables and
//! manage peer sessions via gRPC without knowing about tonic internals.

use std::sync::Arc;

use tonic::transport::Channel;

use crate::control::subscription_engine::push::{PushResponse, SfuNodeClient};
use crate::forwarding::subscription_table::{EgressEntry, SubscriptionTable};
use crate::types::{LayerConfig, NodeId, PeerId, SfuError, SfuResult};

use super::sfu_node_proto::{
    sfu_node_control_client::SfuNodeControlClient,
    AddIceCandidateRequest, EgressEntryPb, InitIceRequest, LayerConfigPb,
    SetSubscriptionTableRequest, SsrcEgressList, TeardownPeerRequest,
    UpdateLayerConfigRequest,
};

// ---------------------------------------------------------------------------
// SfuNodeGrpcClient
// ---------------------------------------------------------------------------

/// Thin wrapper around the tonic-generated `SfuNodeControlClient<Channel>`.
///
/// Cheaply cloneable (the inner `Channel` is an `Arc`).
#[derive(Clone)]
pub struct SfuNodeGrpcClient {
    inner: SfuNodeControlClient<Channel>,
}

impl SfuNodeGrpcClient {
    /// Connect to an SFU node's control gRPC service at `addr` (e.g. `"http://10.0.0.1:5052"`).
    pub async fn connect(addr: String) -> SfuResult<Self> {
        let channel = Channel::from_shared(addr.clone())
            .map_err(|e| SfuError::Internal(format!("invalid gRPC addr {addr}: {e}")))?
            .connect()
            .await
            .map_err(|e| SfuError::Internal(format!("gRPC connect to {addr} failed: {e}")))?;

        Ok(Self { inner: SfuNodeControlClient::new(channel) })
    }

    /// Call `InitIce` to register a new peer session on the SFU node.
    ///
    /// Returns `(answer_sdp, ice_candidates)`.
    pub async fn init_ice(
        &self,
        peer_id:   &PeerId,
        room_id:   &crate::types::RoomId,
        offer_sdp: &str,
    ) -> SfuResult<(String, Vec<String>)> {
        let req = InitIceRequest {
            peer_id:   peer_id.0.clone(),
            room_id:   room_id.0.clone(),
            offer_sdp: offer_sdp.to_string(),
        };
        let resp = self.inner.clone().init_ice(req).await
            .map_err(|e| SfuError::Internal(format!("InitIce RPC failed: {e}")))?
            .into_inner();
        Ok((resp.answer_sdp, resp.ice_candidates))
    }

    /// Call `TeardownPeer` to free the ICE/DTLS/SRTP session on the SFU node.
    pub async fn teardown_peer(&self, peer_id: &PeerId) -> SfuResult<()> {
        let req = TeardownPeerRequest { peer_id: peer_id.0.clone() };
        self.inner.clone().teardown_peer(req).await
            .map_err(|e| SfuError::Internal(format!("TeardownPeer RPC failed: {e}")))?;
        Ok(())
    }

    /// Forward a trickle ICE candidate to the SFU node.
    ///
    /// Best-effort: errors are logged but not propagated (the ICE process
    /// will time out and retry automatically if a candidate is missed).
    pub async fn add_ice_candidate(&self, peer_id: &PeerId, candidate: &str) -> SfuResult<()> {
        let req = AddIceCandidateRequest {
            peer_id:   peer_id.0.clone(),
            candidate: candidate.to_string(),
        };
        self.inner.clone().add_ice_candidate(req).await
            .map_err(|e| SfuError::Internal(format!("AddIceCandidate RPC failed: {e}")))?;
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// SfuNodeClient trait implementation (used by subscription_engine::push)
// ---------------------------------------------------------------------------

#[async_trait::async_trait]
impl SfuNodeClient for SfuNodeGrpcClient {
    async fn set_subscription_table(
        &self,
        node_id: &NodeId,
        table:   &SubscriptionTable,
    ) -> SfuResult<PushResponse> {
        let ssrc_entries = table_to_proto(node_id, table);
        let req = SetSubscriptionTableRequest {
            node_id:     node_id.0.clone(),
            version:     table.version,
            ssrc_entries,
        };
        let resp = self.inner.clone().set_subscription_table(req).await
            .map_err(|e| SfuError::Internal(format!("SetSubscriptionTable RPC failed: {e}")))?
            .into_inner();
        Ok(PushResponse {
            applied_version: resp.applied_version,
            was_stale:       resp.was_stale,
        })
    }

    async fn update_layer_config(
        &self,
        _node_id:      &NodeId,
        subscriber_id: &PeerId,
        ssrc:          u32,
        new_layer:     LayerConfig,
    ) -> SfuResult<()> {
        let req = UpdateLayerConfigRequest {
            subscriber_id: subscriber_id.0.clone(),
            ssrc,
            new_layer: Some(LayerConfigPb {
                spatial:  new_layer.spatial as u32,
                temporal: new_layer.temporal as u32,
            }),
        };
        let resp = self.inner.clone().update_layer_config(req).await
            .map_err(|e| SfuError::Internal(format!("UpdateLayerConfig RPC failed: {e}")))?
            .into_inner();
        if !resp.ok {
            return Err(SfuError::Internal(format!(
                "UpdateLayerConfig rejected: {}", resp.error_detail
            )));
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Proto conversion helpers
// ---------------------------------------------------------------------------

fn table_to_proto(node_id: &NodeId, table: &SubscriptionTable) -> Vec<SsrcEgressList> {
    table
        .entries
        .iter()
        .map(|(&ssrc, entries)| SsrcEgressList {
            ssrc,
            entries: entries.iter().map(egress_to_proto).collect(),
        })
        .collect()
}

fn egress_to_proto(e: &EgressEntry) -> EgressEntryPb {
    EgressEntryPb {
        subscriber_id:    e.subscriber_id.0.clone(),
        transport_key:    e.transport_key.0,
        simulcast_config: Some(LayerConfigPb {
            spatial:  e.simulcast_config.spatial as u32,
            temporal: e.simulcast_config.temporal as u32,
        }),
        max_bitrate_kbps: e.max_bitrate_kbps,
        active:           e.active,
        ssrc_remap:       e.ssrc_remap,
        peer_addr:  e.peer_addr.map(|a| a.to_string()).unwrap_or_default(),
        relay_node: e.relay_node.as_ref().map(|n| n.0.clone()).unwrap_or_default(),
    }
}
