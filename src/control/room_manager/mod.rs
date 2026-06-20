//! Room Manager — room lifecycle, participant placement, topology, migration.
//!
//! ## Responsibilities
//!
//! - Room creation, configuration, and destruction.
//! - Per-participant placement decisions (which SFU node).
//! - Room topology tracking (who is where, which relay edges exist).
//! - Participant migration coordination (rebalancing and failure recovery).
//! - Triggering Subscription Engine recomputes after topology changes.
//!
//! ## What is delegated
//!
//! - Placement algorithm → `PlacementPolicy` (Policy Executor).
//! - Which tracks to receive → Subscription Engine.
//! - Relay path selection → `CascadeRoutingPolicy` (Policy Executor).
//!
//! See `docs/control-plane/room-manager.md` for full specification.

pub mod cascade;
pub mod lifecycle;
pub mod migration;
pub mod placement;
pub mod topology;

use crate::control::subscription_engine::{SubscriptionEngineApi, SubscriptionTrigger};
use crate::policy::client::PolicyClient;
use crate::rpc::sfu_node_pool::SfuNodeClientPool;
use crate::state::raft::commands::{RaftCommand, RaftOutcome};
use crate::state::ClusterStateStore;
use crate::types::*;

use cascade::CascadeGraphBuilder;
use lifecycle::validate_room_id;
use migration::MigrationCoordinator;
use placement::{build_placement_context, select_fallback_node, validate_placement, validate_room_capacity};
use topology::TopologyTracker;

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::broadcast;

// ---------------------------------------------------------------------------
// Public API traits / structs
// ---------------------------------------------------------------------------

/// SDP answer, ICE candidates, and SFU node identity returned to the joining peer.
pub struct JoinResponse {
    pub answer_sdp:     String,
    pub ice_candidates: Vec<String>,
    /// The SFU node that will host this peer session.
    /// Used by the session layer to forward trickle ICE candidates.
    pub node_id:        NodeId,
}

/// Room Manager API — consumed by the Signal Gateway.
#[async_trait::async_trait]
pub trait RoomManagerApi: Send + Sync {
    async fn create_room(&self, room_id: RoomId, config: RoomConfig) -> SfuResult<()>;
    async fn destroy_room(&self, room_id: &RoomId) -> SfuResult<()>;
    async fn participant_join(
        &self,
        room_id:   &RoomId,
        peer:      PeerInfo,
        offer_sdp: String,
    ) -> SfuResult<JoinResponse>;
    async fn participant_leave(&self, room_id: &RoomId, peer_id: &PeerId) -> SfuResult<()>;
    async fn handle_node_failed(&self, node_id: &NodeId) -> SfuResult<()>;
    async fn handle_rebalancing_needed(&self, node_id: &NodeId) -> SfuResult<()>;
    /// Return all room IDs currently pinned to a given SFU node.
    fn rooms_on_node(&self, node_id: &NodeId) -> Vec<RoomId>;
    /// Subscribe to room events (participant join/leave, ICE restart).
    ///
    /// Each call returns a new `Receiver` from the same broadcast channel.
    /// Callers should subscribe once at startup and drive the channel in a loop.
    fn subscribe_events(&self) -> tokio::sync::broadcast::Receiver<RoomEvent>;
}

// ---------------------------------------------------------------------------
// RoomManager struct
// ---------------------------------------------------------------------------

/// The Room Manager — the highest-stakes control plane service.
///
/// Holds references to all collaborators. Emits `RoomEvent`s on `event_tx`
/// so the Signal Gateway can push real-time notifications to connected clients.
pub struct RoomManager {
    state_store:         Arc<dyn ClusterStateStore>,
    policy_client:       Arc<PolicyClient>,
    subscription_engine: Arc<dyn SubscriptionEngineApi>,

    /// gRPC client pool — drives ICE init and peer teardown on SFU nodes.
    sfu_pool: Arc<SfuNodeClientPool>,

    /// In-memory topology tracker — updated on every Raft commit event.
    topology_tracker: Arc<TopologyTracker>,

    /// Cascade relay graph builder (calls CascadeRoutingPolicy).
    cascade_builder: Arc<CascadeGraphBuilder>,

    /// Migration coordinator (4-phase protocol + rate limiting).
    migration_coord: Arc<MigrationCoordinator>,

    /// Broadcast bus for room lifecycle events consumed by the Signal Gateway.
    event_tx: broadcast::Sender<RoomEvent>,
}

impl RoomManager {
    pub fn new(
        state_store:         Arc<dyn ClusterStateStore>,
        policy_client:       Arc<PolicyClient>,
        subscription_engine: Arc<dyn SubscriptionEngineApi>,
        sfu_pool:            Arc<SfuNodeClientPool>,
    ) -> Self {
        let cascade_builder = Arc::new(CascadeGraphBuilder::new(Arc::clone(&policy_client)));
        let migration_coord = Arc::new(MigrationCoordinator::new(10));
        let (event_tx, _) = crate::types::room_event_channel();

        Self {
            state_store,
            policy_client,
            subscription_engine,
            sfu_pool,
            topology_tracker: Arc::new(TopologyTracker::new()),
            cascade_builder,
            migration_coord,
            event_tx,
        }
    }

    /// Subscribe to room lifecycle events (join / leave / ICE restart).
    ///
    /// Call this once at startup to wire the Signal Gateway's `NotifyDispatcher`.
    pub fn subscribe_events(&self) -> broadcast::Receiver<RoomEvent> {
        self.event_tx.subscribe()
    }

    // -------------------------------------------------------------------------
    // Internal helpers
    // -------------------------------------------------------------------------

    /// Build a `PolicyContext` for a room from gossip hot-tier data.
    fn build_context_for_room(
        &self,
        room_id: &RoomId,
        config: &RoomConfig,
    ) -> PolicyContext {
        let cluster = self.state_store.get_cluster_snapshot();
        let topology = self.topology_tracker.get(room_id);
        let participants = topology
            .as_ref()
            .map(|t| participants_as_info(t))
            .unwrap_or_default();
        let relay_edges = topology
            .as_ref()
            .map(|t| t.relay_graph.clone())
            .unwrap_or_default();
        let version = topology.as_ref().map(|t| t.version).unwrap_or(0);

        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;

        PolicyContext {
            cluster,
            room: RoomState {
                room_id:     room_id.clone(),
                config:      config.clone(),
                participants,
                relay_edges,
                version,
            },
            config:            config.policy_hints.clone(),
            timestamp_unix_ms: now_ms,
        }
    }

    /// Perform the placement flow for a single participant.
    ///
    /// 1. Read gossip hot tier → cluster snapshot.
    /// 2. Call PlacementPolicy.
    /// 3. Validate (capacity check + staleness buffer).
    /// 4. Fallback if invalid.
    async fn decide_placement(
        &self,
        room_id: &RoomId,
        config:  &RoomConfig,
        peer:    &PeerInfo,
    ) -> SfuResult<PlacementDecision> {
        let context = self.build_context_for_room(room_id, config);

        // Check co-location threshold first (platform-enforced strategy).
        let participant_count = self
            .topology_tracker
            .get(room_id)
            .map(|t| t.participants.len())
            .unwrap_or(0);

        // Enforce max_participants ceiling.
        validate_room_capacity(config, participant_count)?;

        // Call PlacementPolicy (falls back to built-in default on timeout).
        let decision = self
            .policy_client
            .evaluate_placement(&context, peer)
            .await?;

        // Validate the returned decision against current cluster state.
        match validate_placement(&decision, &context.cluster) {
            Ok(()) => Ok(decision),
            Err(_) => {
                tracing::warn!(
                    %room_id,
                    peer_id = %peer.peer_id,
                    chosen_node = %decision.node_id,
                    "Placement decision failed validation — using fallback"
                );
                select_fallback_node(&context.cluster)
            }
        }
    }

    /// Write the placement to Raft and return the topology version.
    async fn write_placement(
        &self,
        room_id:  &RoomId,
        peer_id:  &PeerId,
        node_id:  &NodeId,
    ) -> SfuResult<u64> {
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;

        let response = self
            .state_store
            .write_command(RaftCommand::PlaceParticipant {
                room_id:      room_id.clone(),
                peer_id:      peer_id.clone(),
                node_id:      node_id.clone(),
                joined_at_ms: now_ms,
            })
            .await?;

        match &response.outcome {
            RaftOutcome::RoomNotFound(r) => {
                return Err(SfuError::RoomNotFound(r.0.clone()));
            }
            RaftOutcome::Ok | RaftOutcome::Noop => {}
        }

        Ok(response.log_index)
    }
}

// ---------------------------------------------------------------------------
// RoomManagerApi implementation
// ---------------------------------------------------------------------------

#[async_trait::async_trait]
impl RoomManagerApi for RoomManager {
    // -------------------------------------------------------------------------
    // create_room
    // -------------------------------------------------------------------------

    async fn create_room(&self, room_id: RoomId, config: RoomConfig) -> SfuResult<()> {
        validate_room_id(&room_id)?;

        tracing::info!(%room_id, strategy = ?config.placement_strategy, "RM: creating room");

        self.state_store
            .write_command(RaftCommand::CreateRoom {
                room_id: room_id.clone(),
                config,
            })
            .await?;

        tracing::info!(%room_id, "RM: room created");
        Ok(())
    }

    // -------------------------------------------------------------------------
    // destroy_room
    // -------------------------------------------------------------------------

    async fn destroy_room(&self, room_id: &RoomId) -> SfuResult<()> {
        tracing::info!(%room_id, "RM: destroying room");

        // Evict all participants (so their ICE/DTLS sessions are torn down).
        if let Some(topology) = self.topology_tracker.get(room_id) {
            for peer_id in topology.participants.keys() {
                if let Err(e) = self.participant_leave(room_id, peer_id).await {
                    tracing::warn!(
                        %room_id,
                        %peer_id,
                        error = %e,
                        "RM: error evicting peer during destroy"
                    );
                }
            }
        }

        self.state_store
            .write_command(RaftCommand::DestroyRoom {
                room_id: room_id.clone(),
            })
            .await?;

        self.topology_tracker.remove(room_id);
        tracing::info!(%room_id, "RM: room destroyed");
        Ok(())
    }

    // -------------------------------------------------------------------------
    // participant_join
    // -------------------------------------------------------------------------
    //
    // Full join flow (see architecture.md § Participant Join Flow):
    //   1. Decide placement (PlacementPolicy + validation).
    //   2. Write PlaceParticipant to Raft.
    //   3. Call InitIce on target SFU node via SfuNodeControl gRPC.
    //   4. Trigger SE recompute.
    //   5. Return answer SDP + ICE candidates to gateway.

    async fn participant_join(
        &self,
        room_id:   &RoomId,
        peer:      PeerInfo,
        _offer_sdp: String,
    ) -> SfuResult<JoinResponse> {
        tracing::info!(%room_id, peer_id = %peer.peer_id, "RM: participant joining");

        // ── 1. Decide placement ───────────────────────────────────────────
        // Fetch room config from Raft (linearizable read to get correct config).
        let room_placement = self.state_store.get_room_placement(room_id).await?;
        let config = room_placement
            .as_ref()
            .map(|p| p.config.clone())
            .unwrap_or_default();

        let decision = self.decide_placement(room_id, &config, &peer).await?;

        tracing::info!(
            %room_id,
            peer_id = %peer.peer_id,
            node_id = %decision.node_id,
            reason  = %decision.reason,
            "RM: placement decision"
        );

        // ── 2. Write placement to Raft ────────────────────────────────────
        let version = self
            .write_placement(room_id, &peer.peer_id, &decision.node_id)
            .await?;

        tracing::debug!(%room_id, version, "RM: placement committed to Raft");

        // ── 3. Init ICE on target SFU node ───────────────────────────────────
        let (answer_sdp, ice_candidates) = match self.sfu_pool
            .get_or_connect(&decision.node_id)
            .await
        {
            Ok(client) => {
                match client.init_ice(&peer.peer_id, room_id, &_offer_sdp).await {
                    Ok(pair) => pair,
                    Err(e) => {
                        tracing::warn!(
                            %room_id,
                            peer_id = %peer.peer_id,
                            error = %e,
                            "RM: InitIce RPC failed — returning stub SDP"
                        );
                        // Fallback stub so join does not hard-fail during development.
                        (
                            format!("v=0\r\no=- {} 0 IN IP4 0.0.0.0\r\n", version),
                            vec![format!("candidate:1 1 UDP 2130706431 {} 10000 typ host",
                                decision.node_id)],
                        )
                    }
                }
            }
            Err(e) => {
                tracing::warn!(%room_id, peer_id = %peer.peer_id, error = %e,
                    "RM: no gRPC client for node — returning stub SDP");
                (
                    format!("v=0\r\no=- {} 0 IN IP4 0.0.0.0\r\n", version),
                    vec![format!("candidate:1 1 UDP 2130706431 {} 10000 typ host",
                        decision.node_id)],
                )
            }
        };

        // ── 4. Trigger SE recompute ───────────────────────────────────────
        // The Subscription Engine normally picks this up from the Raft commit
        // event listener. We also call it directly to ensure zero propagation
        // delay on the join path.
        if let Some(topology) = self.topology_tracker.get(room_id) {
            self.subscription_engine
                .recompute_subscriptions(
                    room_id,
                    &topology,
                    SubscriptionTrigger::ParticipantJoined(peer.peer_id.clone()),
                )
                .await?;
        }

        tracing::info!(
            %room_id,
            peer_id = %peer.peer_id,
            node_id = %decision.node_id,
            "RM: participant join complete"
        );

        // Notify the Signal Gateway so other room members receive PeerJoined.
        let _ = self.event_tx.send(RoomEvent::ParticipantJoined {
            room_id:   room_id.clone(),
            peer_id:   peer.peer_id.clone(),
            track_ids: vec![],
        });

        Ok(JoinResponse { answer_sdp, ice_candidates, node_id: decision.node_id })
    }

    // -------------------------------------------------------------------------
    // participant_leave
    // -------------------------------------------------------------------------

    async fn participant_leave(&self, room_id: &RoomId, peer_id: &PeerId) -> SfuResult<()> {
        tracing::info!(%room_id, %peer_id, "RM: participant leaving");

        // Write eviction to Raft (linearizable).
        self.state_store
            .write_command(RaftCommand::EvictParticipant {
                room_id: room_id.clone(),
                peer_id: peer_id.clone(),
            })
            .await?;

        // Teardown is in the topology block below (after SE recompute)
        // so we know the peer's node_id from the pre-eviction topology snapshot.

        // Trigger SE recompute so orphaned subscriptions are removed.
        if let Some(topology) = self.topology_tracker.get(room_id) {
            // Find which node this peer was on so we can teardown.
            let peer_node = topology
                .participants
                .get(peer_id)
                .map(|ps| ps.node.clone());

            if let Err(e) = self
                .subscription_engine
                .recompute_subscriptions(
                    room_id,
                    &topology,
                    SubscriptionTrigger::ParticipantLeft(peer_id.clone()),
                )
                .await
            {
                tracing::warn!(%room_id, %peer_id, error = %e, "RM: SE recompute after leave failed");
            }

            // Teardown the ICE/DTLS session on the SFU node.
            if let Some(node_id) = peer_node {
                match self.sfu_pool.get_or_connect(&node_id).await {
                    Ok(client) => {
                        if let Err(e) = client.teardown_peer(peer_id).await {
                            tracing::warn!(%room_id, %peer_id, error = %e,
                                "RM: TeardownPeer RPC failed");
                        }
                    }
                    Err(e) => {
                        tracing::warn!(%room_id, %peer_id, error = %e,
                            "RM: no gRPC client for node during leave");
                    }
                }
            }
        }

        // Notify the Signal Gateway so other room members receive PeerLeft.
        let _ = self.event_tx.send(RoomEvent::ParticipantLeft {
            room_id: room_id.clone(),
            peer_id: peer_id.clone(),
        });

        tracing::info!(%room_id, %peer_id, "RM: participant left");
        Ok(())
    }

    // -------------------------------------------------------------------------
    // handle_node_failed
    // -------------------------------------------------------------------------
    //
    // Node failure recovery (see architecture.md § Node Failure Recovery):
    //   1. Get all rooms on the failed node from the topology tracker.
    //   2. For each room, call PlacementPolicy for the orphaned peers.
    //   3. Batch-write new placements to Raft.
    //   4. Signal ICE restart to affected clients via the Signal Gateway.
    //      Target: all ICERestart signals sent within 3 s of this call.

    async fn handle_node_failed(&self, node_id: &NodeId) -> SfuResult<()> {
        tracing::warn!(%node_id, "RM: handling node failure");

        let affected_rooms = self.topology_tracker.rooms_on_node(node_id);

        if affected_rooms.is_empty() {
            tracing::info!(%node_id, "RM: no rooms affected by node failure");
            return Ok(());
        }

        tracing::warn!(
            %node_id,
            room_count = affected_rooms.len(),
            "RM: migrating participants from failed node"
        );

        for room_id in affected_rooms {
            if let Err(e) = self.recover_room_from_failed_node(&room_id, node_id).await {
                tracing::error!(
                    %room_id,
                    %node_id,
                    error = %e,
                    "RM: failed to recover room from node failure"
                );
            }
        }

        Ok(())
    }

    // -------------------------------------------------------------------------
    // handle_rebalancing_needed
    // -------------------------------------------------------------------------

    async fn handle_rebalancing_needed(&self, node_id: &NodeId) -> SfuResult<()> {
        tracing::info!(%node_id, "RM: evaluating rebalancing");

        let cluster = self.state_store.get_cluster_snapshot();
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;

        let context = PolicyContext {
            cluster: cluster.clone(),
            room:    RoomState {
                room_id:      RoomId("".to_string()),
                config:       RoomConfig::default(),
                participants: Vec::new(),
                relay_edges:  Vec::new(),
                version:      0,
            },
            config:            Default::default(),
            timestamp_unix_ms: now_ms,
        };

        let decision = self
            .policy_client
            .evaluate_rebalancing(&context, node_id, RebalancingTrigger::CpuThreshold)
            .await?;

        if !decision.should_rebalance {
            tracing::info!(%node_id, reason = %decision.reason, "RM: rebalancing not needed");
            return Ok(());
        }

        tracing::info!(
            %node_id,
            migrations = decision.migrations.len(),
            reason = %decision.reason,
            "RM: initiating rebalancing wave"
        );

        // Execute migrations wave (max 20% concurrently).
        for req in decision.migrations {
            let coord = Arc::clone(&self.migration_coord);
            let peer_id = req.peer_id.clone();
            let room_id_clone = find_room_for_peer(&peer_id, &self.topology_tracker);

            let Some(room_id) = room_id_clone else {
                tracing::warn!(%peer_id, "RM: peer not found in any room — skipping migration");
                continue;
            };

            if let Err(e) = coord
                .phase1_prepare(
                    req.peer_id.clone(),
                    room_id,
                    req.from_node.clone(),
                    req.to_node.clone(),
                )
                .await
            {
                tracing::warn!(
                    peer_id = %req.peer_id,
                    error = %e,
                    "RM: could not start migration (rate limit or prepare failed)"
                );
            }
        }

        Ok(())
    }
    fn rooms_on_node(&self, node_id: &NodeId) -> Vec<RoomId> {
        self.topology_tracker.rooms_on_node(node_id)
    }

    fn subscribe_events(&self) -> tokio::sync::broadcast::Receiver<RoomEvent> {
        self.event_tx.subscribe()
    }
}

// ---------------------------------------------------------------------------
// Node failure recovery helper
// ---------------------------------------------------------------------------

impl RoomManager {
    async fn recover_room_from_failed_node(
        &self,
        room_id: &RoomId,
        failed_node: &NodeId,
    ) -> SfuResult<()> {
        let topology = match self.topology_tracker.get(room_id) {
            Some(t) => t,
            None => {
                tracing::warn!(%room_id, "RM: topology not in tracker for room on failed node");
                return Ok(());
            }
        };

        // Collect orphaned peers (those on the failed node).
        let orphaned: Vec<&PeerId> = topology
            .participants
            .values()
            .filter(|p| &p.node == failed_node)
            .map(|p| &p.peer_id)
            .collect();

        if orphaned.is_empty() {
            return Ok(());
        }

        tracing::warn!(
            %room_id,
            %failed_node,
            count = orphaned.len(),
            "RM: re-placing orphaned peers after node failure"
        );

        let config = self
            .state_store
            .get_room_placement(room_id)
            .await?
            .map(|p| p.config.clone())
            .unwrap_or_default();

        // Build cluster snapshot *excluding* the failed node for policy calls.
        let mut cluster = self.state_store.get_cluster_snapshot();
        cluster.nodes.retain(|n| &n.node_id != failed_node);

        for peer_id in &orphaned {
            // Derive the media kind from the participant's existing tracks in
            // the topology — any video track means the peer is a video publisher.
            let participant = topology.participants.get(*peer_id);
            let publishing = participant
                .and_then(|p| {
                    let has_video = p.publisher_tracks.iter()
                        .any(|t| t.kind == MediaKind::Video);
                    if has_video { Some(MediaKind::Video) } else { None }
                })
                .unwrap_or(MediaKind::Audio);

            let peer_info = PeerInfo {
                peer_id:    (*peer_id).clone(),
                region:     String::new(),
                publishing,
            };

            let context = build_placement_context(
                cluster.clone(),
                room_id,
                config.clone(),
                Vec::new(),
            );

            let decision = match self.policy_client.evaluate_placement(&context, &peer_info).await {
                Ok(d) => d,
                Err(e) => {
                    tracing::warn!(%room_id, %peer_id, error = %e, "placement policy failed — using fallback");
                    select_fallback_node(&cluster)?
                }
            };

            match self.write_placement(room_id, peer_id, &decision.node_id).await {
                Ok(version) => {
                    tracing::info!(
                        %room_id,
                        %peer_id,
                        new_node = %decision.node_id,
                        version,
                        "RM: peer re-placed after node failure"
                    );
                    // Signal the new node to prepare ICE for this peer.
                    match self.sfu_pool.get_or_connect(&decision.node_id).await {
                        Ok(client) => {
                            match client.init_ice(peer_id, room_id, "").await {
                                Ok((answer_sdp, ice_candidates)) => {
                                    let creds = extract_ice_credentials(&answer_sdp);
                                    // Signal affected peer to restart ICE on the new node.
                                    let _ = self.event_tx.send(RoomEvent::IceRestartRequired {
                                        peer_id:        (*peer_id).clone(),
                                        target_node_id: decision.node_id.0.clone(),
                                        ice_ufrag:      creds.ufrag,
                                        ice_pwd:        creds.pwd,
                                        ice_candidates,
                                    });
                                }
                                Err(e) => {
                                    tracing::warn!(%room_id, %peer_id, error = %e,
                                        "RM: InitIce on new node after failure failed");
                                }
                            }
                        }
                        Err(e) => {
                            tracing::warn!(%room_id, %peer_id, error = %e,
                                "RM: no gRPC client for new node after failure");
                        }
                    }
                }
                Err(e) => {
                    tracing::error!(%room_id, %peer_id, error = %e, "RM: failed to write new placement");
                }
            }
        }

        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Topology tracker update (called by the Raft commit listener)
// ---------------------------------------------------------------------------

impl RoomManager {
    /// Update the in-memory topology tracker when the Raft state machine
    /// commits a room-affecting command.
    ///
    /// Should be wired to the Raft commit event stream (see
    /// `state::subscribe_commits`).
    pub fn on_topology_commit(&self, topology: RoomTopology) {
        self.topology_tracker.upsert(topology);
    }

    /// Remove room state after `DestroyRoom` is committed.
    pub fn on_room_destroyed(&self, room_id: &RoomId) {
        self.topology_tracker.remove(room_id);
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn participants_as_info(topology: &RoomTopology) -> Vec<ParticipantInfo> {
    use std::time::{SystemTime, UNIX_EPOCH};
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64;

    topology
        .participants
        .values()
        .map(|ps| ParticipantInfo {
            peer_id:           ps.peer_id.clone(),
            node_id:           ps.node.clone(),
            publisher_tracks:  ps.publisher_tracks.clone(),
            state:             ps.state,
            region:            String::new(),
            joined_at_unix_ms: now_ms - ps.joined_at.elapsed().as_millis() as i64,
            is_idle:           false,
        })
        .collect()
}

/// Find the room a peer currently belongs to using the topology tracker.
fn find_room_for_peer(peer_id: &PeerId, tracker: &TopologyTracker) -> Option<RoomId> {
    for room_id in tracker.all_rooms() {
        if let Some(topo) = tracker.get(&room_id) {
            if topo.participants.contains_key(peer_id) {
                return Some(room_id);
            }
        }
    }
    None
}
