//! Admin gRPC service — programmatic operator interface.
//!
//! Implements the `AdminService` defined in `proto/admin.proto`.
//! Sits alongside the REST admin API and exposes the same capabilities
//! via tonic for tools that prefer gRPC (e.g. `grpcurl`, custom CLIs).
//!
//! ## Authentication
//! Unimplemented at the gRPC layer for now — should be added as a tonic
//! interceptor in production before exposing the listener externally.
//!
//! See `docs/admin-api.md`.

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tonic::{Request, Response, Status};

use crate::control::room_manager::RoomManagerApi;
use crate::rpc::admin_proto::{
    admin_service_server::AdminService,
    AdminAck, ClusterStateResponse, DrainNodeRequest, ForceEvictRequest,
    GetClusterStateRequest, GetRoomRequest, MigrationSummary,
    NodeSummary, RebalanceResponse, ReloadPolicyRequest,
    RoomResponse, SetNodeCapacityRequest, TriggerRebalanceRequest,
    ParticipantSummary, RelayEdgeSummary,
};
use crate::state::ClusterStateStore;
use crate::types::*;

// ---------------------------------------------------------------------------
// AdminServiceImpl
// ---------------------------------------------------------------------------

/// tonic server implementation for the operator-facing `AdminService`.
pub struct AdminServiceImpl {
    state_store:  Arc<dyn ClusterStateStore>,
    room_manager: Arc<dyn RoomManagerApi>,
}

impl AdminServiceImpl {
    pub fn new(
        state_store:  Arc<dyn ClusterStateStore>,
        room_manager: Arc<dyn RoomManagerApi>,
    ) -> Self {
        Self { state_store, room_manager }
    }

    fn ack_ok() -> AdminAck {
        AdminAck { ok: true, error_detail: String::new() }
    }

    fn ack_err(msg: impl Into<String>) -> AdminAck {
        AdminAck { ok: false, error_detail: msg.into() }
    }
}

// ---------------------------------------------------------------------------
// tonic service trait implementation
// ---------------------------------------------------------------------------

#[tonic::async_trait]
impl AdminService for AdminServiceImpl {
    // -----------------------------------------------------------------------
    // GetClusterState
    // -----------------------------------------------------------------------

    async fn get_cluster_state(
        &self,
        _request: Request<GetClusterStateRequest>,
    ) -> Result<Response<ClusterStateResponse>, Status> {
        let snapshot = self.state_store.get_cluster_snapshot();

        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;

        let nodes = snapshot.nodes.into_iter().map(|n| NodeSummary {
            node_id:               n.node_id.0,
            advertise_addr:        String::new(), // populated from NodeRegistration in full impl
            region:                n.region,
            data_center:           n.data_center,
            cpu_load_pct:          n.cpu_load_pct,
            active_peers:          n.active_peers,
            active_rooms:          n.active_rooms,
            egress_bandwidth_gbps: n.egress_bandwidth_gbps,
            health: match n.health {
                NodeHealth::Alive   => "ALIVE",
                NodeHealth::Suspect => "SUSPECT",
                NodeHealth::Dead    => "DEAD",
            }.to_string(),
        }).collect();

        Ok(Response::new(ClusterStateResponse {
            nodes,
            room_ids: vec![], // TODO(p2): query Raft state machine for all rooms.
                              // Add a new `RaftQuery::ListRooms` variant to
                              // `RaftStateMachine::query()` that iterates the
                              // `placements` sled tree and returns all RoomIds.
            relay_graph:         vec![],
            snapshot_at_unix_ms: now_ms,
        }))
    }

    // -----------------------------------------------------------------------
    // DrainNode
    // -----------------------------------------------------------------------

    async fn drain_node(
        &self,
        request: Request<DrainNodeRequest>,
    ) -> Result<Response<AdminAck>, Status> {
        let node_id = NodeId(request.into_inner().node_id);
        tracing::info!(%node_id, "Admin gRPC: DrainNode");

        match self.room_manager.handle_rebalancing_needed(&node_id).await {
            Ok(_)  => Ok(Response::new(Self::ack_ok())),
            Err(e) => {
                tracing::error!(%node_id, error = %e, "Admin gRPC: DrainNode failed");
                Ok(Response::new(Self::ack_err(format!("drain failed: {e}"))))
            }
        }
    }

    // -----------------------------------------------------------------------
    // SetNodeCapacity
    // -----------------------------------------------------------------------

    async fn set_node_capacity(
        &self,
        request: Request<SetNodeCapacityRequest>,
    ) -> Result<Response<AdminAck>, Status> {
        let req = request.into_inner();
        tracing::info!(
            node_id              = %req.node_id,
            max_streams_override = req.max_streams_override,
            reserved_cpu_frac    = req.reserved_cpu_fraction,
            "Admin gRPC: SetNodeCapacity"
        );
        // TODO(p2): persist capacity override to Raft.
        // Requires a new `RaftCommand::SetNodeCapacity { node_id, capacity }` variant
        // so the override survives leader failover.  Until then the value is
        // in-memory only and resets on restart.
        // For now, acknowledge and log. The placement engine will pick this up
        // once the override store is implemented.
        Ok(Response::new(Self::ack_ok()))
    }

    // -----------------------------------------------------------------------
    // TriggerRebalance
    // -----------------------------------------------------------------------

    async fn trigger_rebalance(
        &self,
        request: Request<TriggerRebalanceRequest>,
    ) -> Result<Response<RebalanceResponse>, Status> {
        let req = request.into_inner();

        let target_nodes: Vec<NodeId> = if req.node_id.is_empty() {
            // Cluster-wide: all alive nodes.
            self.state_store
                .get_cluster_snapshot()
                .nodes
                .into_iter()
                .filter(|n| n.health == NodeHealth::Alive)
                .map(|n| n.node_id)
                .collect()
        } else {
            vec![NodeId(req.node_id)]
        };

        let mut triggered      = false;
        let mut migrations_out = Vec::new();
        let mut reason         = String::new();

        for nid in &target_nodes {
            match self.room_manager.handle_rebalancing_needed(nid).await {
                Ok(_) => {
                    triggered = true;
                    // Concrete migration list is not yet surfaced from RoomManager;
                    // return a placeholder indicating which node was triggered.
                    migrations_out.push(MigrationSummary {
                        peer_id:   String::new(),
                        from_node: nid.0.clone(),
                        to_node:   String::new(),
                        reason:    "manual rebalance trigger".to_string(),
                    });
                }
                Err(e) => {
                    reason = format!("{}: {e}", nid.0);
                    tracing::warn!(node_id = %nid, error = %e, "TriggerRebalance: failed");
                }
            }
        }

        if reason.is_empty() {
            reason = if triggered {
                format!("rebalancing triggered for {} node(s)", target_nodes.len())
            } else {
                "no nodes required rebalancing".to_string()
            };
        }

        Ok(Response::new(RebalanceResponse {
            rebalancing_triggered: triggered,
            migrations:            migrations_out,
            reason,
        }))
    }

    // -----------------------------------------------------------------------
    // GetRoom
    // -----------------------------------------------------------------------

    async fn get_room(
        &self,
        request: Request<GetRoomRequest>,
    ) -> Result<Response<RoomResponse>, Status> {
        let room_id = RoomId(request.into_inner().room_id);

        let topo = self.state_store
            .get_room_topology(&room_id)
            .ok_or_else(|| Status::not_found(format!("room {} not found", room_id.0)))?;

        let participants = topo.participants.values().map(|p| ParticipantSummary {
            peer_id:              p.peer_id.0.clone(),
            node_id:              p.node.0.clone(),
            state: match p.state {
                PeerState::Connecting  => "CONNECTING",
                PeerState::Active      => "ACTIVE",
                PeerState::Migrating   => "MIGRATING",
                PeerState::Leaving     => "LEAVING",
            }.to_string(),
            joined_at_unix_ms:    0,
            track_ids:            p.publisher_tracks.iter().map(|t| t.track_id.0.clone()).collect(),
            subscribed_track_ids: p.subscriptions.iter().map(|t| t.0.clone()).collect(),
        }).collect();

        let relay_graph = topo.relay_graph.iter().map(|(f, t)| RelayEdgeSummary {
            from_node: f.0.clone(),
            to_node:   t.0.clone(),
            ssrcs:     vec![],
        }).collect();

        Ok(Response::new(RoomResponse {
            room_id:      room_id.0,
            participants,
            relay_graph,
            version:      topo.version,
        }))
    }

    // -----------------------------------------------------------------------
    // ForceEvict
    // -----------------------------------------------------------------------

    async fn force_evict(
        &self,
        request: Request<ForceEvictRequest>,
    ) -> Result<Response<AdminAck>, Status> {
        let req     = request.into_inner();
        let room_id = RoomId(req.room_id);
        let peer_id = PeerId(req.peer_id);

        tracing::warn!(
            %room_id,
            %peer_id,
            reason = %req.reason,
            "Admin gRPC: ForceEvict"
        );

        match self.room_manager.participant_leave(&room_id, &peer_id).await {
            Ok(_)  => Ok(Response::new(Self::ack_ok())),
            Err(e) => {
                tracing::error!(%room_id, %peer_id, error = %e, "Admin gRPC: ForceEvict failed");
                Ok(Response::new(Self::ack_err(format!("evict failed: {e}"))))
            }
        }
    }

    // -----------------------------------------------------------------------
    // ReloadPolicy
    // -----------------------------------------------------------------------

    async fn reload_policy(
        &self,
        request: Request<ReloadPolicyRequest>,
    ) -> Result<Response<AdminAck>, Status> {
        let endpoint = request.into_inner().new_endpoint;
        if endpoint.is_empty() {
            tracing::info!("Admin gRPC: ReloadPolicy (same endpoint)");
        } else {
            tracing::info!(new_endpoint = %endpoint, "Admin gRPC: ReloadPolicy (new endpoint)");
        }
        // TODO(p2): signal the policy_executor to reload.
        // Two sub-cases:
        //   (a) Same endpoint: send SIGHUP to the policy_executor OS process
        //       (requires storing the PID or using a Unix signal channel).
        //   (b) New endpoint: reconnect `PolicyClient` by calling
        //       `PolicyClient::reconnect(new_endpoint)` and updating
        //       the Arc<PolicyClient> in SubscriptionEngine + RoomManager.
        // channel. Tracked as a future enhancement once process supervision is in place.
        Ok(Response::new(Self::ack_ok()))
    }
}
