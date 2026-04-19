//! Room Manager — room lifecycle, participant placement, topology, migration.
//!
//! See `docs/control-plane/room-manager.md` for full specification.

pub mod lifecycle;
pub mod placement;
pub mod topology;
pub mod cascade;
pub mod migration;

use crate::types::*;
use crate::state::ClusterStateStore;
use crate::state::raft::commands::RaftCommand;
use crate::policy::client::PolicyClient;
use crate::control::subscription_engine::SubscriptionEngineApi;
use std::sync::Arc;

/// Room Manager API — consumed by the Signal Gateway.
#[async_trait::async_trait]
pub trait RoomManagerApi: Send + Sync {
    async fn create_room(&self, room_id: RoomId, config: RoomConfig) -> SfuResult<()>;
    async fn destroy_room(&self, room_id: &RoomId) -> SfuResult<()>;
    async fn participant_join(
        &self, room_id: &RoomId, peer: PeerInfo, offer_sdp: String,
    ) -> SfuResult<JoinResponse>;
    async fn participant_leave(&self, room_id: &RoomId, peer_id: &PeerId) -> SfuResult<()>;
    async fn handle_node_failed(&self, node_id: &NodeId) -> SfuResult<()>;
}

/// SDP answer + ICE candidates returned to the joining peer.
pub struct JoinResponse {
    pub answer_sdp:     String,
    pub ice_candidates: Vec<String>,
}

/// The Room Manager implementation.
pub struct RoomManager {
    state_store:         Arc<dyn ClusterStateStore>,
    policy_client:       Arc<PolicyClient>,
    subscription_engine: Arc<dyn SubscriptionEngineApi>,
    // TODO: Signal gateway handle for ICE restart signaling
    // TODO: SFU node control client pool (gRPC to each SFU node)
    // TODO: Migration rate limiter (max 10% concurrent)
    // TODO: Room idle GC worker handle
}

impl RoomManager {
    pub fn new(
        state_store:         Arc<dyn ClusterStateStore>,
        policy_client:       Arc<PolicyClient>,
        subscription_engine: Arc<dyn SubscriptionEngineApi>,
    ) -> Self {
        Self { state_store, policy_client, subscription_engine }
    }
}

#[async_trait::async_trait]
impl RoomManagerApi for RoomManager {
    async fn create_room(&self, room_id: RoomId, config: RoomConfig) -> SfuResult<()> {
        tracing::info!(%room_id, "Creating room");
        self.state_store.write_command(RaftCommand::CreateRoom {
            room_id,
            config,
        }).await?;
        Ok(())
    }

    async fn destroy_room(&self, room_id: &RoomId) -> SfuResult<()> {
        tracing::info!(%room_id, "Destroying room");
        self.state_store.write_command(RaftCommand::DestroyRoom {
            room_id: room_id.clone(),
        }).await?;
        Ok(())
    }

    async fn participant_join(
        &self,
        room_id: &RoomId,
        peer: PeerInfo,
        _offer_sdp: String,
    ) -> SfuResult<JoinResponse> {
        tracing::info!(%room_id, peer_id = %peer.peer_id, "Participant joining");

        // Step 1: Get cluster snapshot from gossip hot tier
        let cluster = self.state_store.get_cluster_snapshot();

        // Step 2: Build policy context
        // TODO: Get room state from Raft/gossip
        // let room_state = ...;
        // let context = PolicyContextBuilder::new()
        //     .cluster(cluster)
        //     .room(room_state)
        //     .build()?;

        // Step 3: Call PlacementPolicy
        // let decision = self.policy_client.evaluate_placement(&context, &peer).await?;

        // Step 4: Validate placement (capacity check)
        // placement::validate_placement(&decision, &cluster)?;

        // Step 5: Write placement to Raft
        // let version = self.state_store.write_command(RaftCommand::PlaceParticipant {
        //     room_id: room_id.clone(),
        //     peer_id: peer.peer_id.clone(),
        //     node_id: decision.node_id.clone(),
        //     version: 0,
        // }).await?;

        // Step 6: Signal SFU node to init ICE
        // let ice_resp = sfu_node_client.init_ice(&peer, &offer_sdp).await?;

        // Step 7: Trigger SE recompute
        // self.subscription_engine.recompute_subscriptions(...).await?;

        // Step 8: Return answer SDP
        let _ = cluster;
        todo!("Implement participant_join")
    }

    async fn participant_leave(&self, room_id: &RoomId, peer_id: &PeerId) -> SfuResult<()> {
        tracing::info!(%room_id, %peer_id, "Participant leaving");
        self.state_store.write_command(RaftCommand::EvictParticipant {
            room_id: room_id.clone(),
            peer_id: peer_id.clone(),
        }).await?;

        // TODO: Tear down ICE/DTLS on the SFU node
        // TODO: Trigger SE recompute
        // TODO: Close orphaned relay streams

        Ok(())
    }

    async fn handle_node_failed(&self, node_id: &NodeId) -> SfuResult<()> {
        tracing::warn!(%node_id, "Handling node failure");

        // TODO: Get rooms on failed node from state store
        // TODO: For each room, call PlacementPolicy for orphaned peers
        // TODO: Batch-write new placements to Raft
        // TODO: Signal ICE restart to affected clients via gateway (< 3s target)
        let _ = node_id;
        todo!("Implement handle_node_failed")
    }
}
