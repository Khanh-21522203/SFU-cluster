//! Subscription Engine — computes and pushes subscription plans.
//!
//! Driven by Raft commit events (not gossip). Zero propagation delay
//! from state change to recompute trigger.
//!
//! ## Component responsibilities
//!
//! - Compute `SubscriptionPlan` per participant via `SubscriptionPolicy`.
//! - Diff new plans against the cached current plans.
//! - Aggregate plans into per-node `SubscriptionTable` snapshots.
//! - Push updated tables to SFU nodes (gRPC — stubbed pending wiring).
//! - Open / close inter-node relay streams via `RelayManagerApi`.
//! - Maintain plan version ordering to prevent stale updates.
//!
//! ## Raft commit listener
//!
//! `SubscriptionEngine::spawn_commit_listener` starts a background Tokio task
//! that subscribes to `ClusterStateStore::subscribe_commits()` and calls
//! `recompute_subscriptions` on every relevant commit event. Events arriving
//! within a 5 ms window are coalesced into a single recompute.
//!
//! See `docs/control-plane/subscription-engine.md` for full specification.

pub mod diff;
pub mod plan;
pub mod push;
pub mod relay_demand;
pub mod versioning;

use crate::policy::client::PolicyClient;
use crate::relay::RelayManagerApi;
use crate::rpc::sfu_node_pool::SfuNodeClientPool;
use crate::state::raft::commands::RaftCommand;
use crate::state::raft::store::RaftCommitEvent;
use crate::state::ClusterStateStore;
use crate::types::*;

use relay_demand::{compute_relay_demand, compute_relay_diff, RelayDemandMatrix};
use versioning::VersionTracker;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::{broadcast, Mutex};
use tokio::time;

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------

/// What triggered the subscription recompute.
#[derive(Debug, Clone)]
pub enum SubscriptionTrigger {
    ParticipantJoined(PeerId),
    ParticipantLeft(PeerId),
    TrackAdded(TrackId),
    TrackRemoved(TrackId),
    ManualChange(PeerId),
    ParticipantMigrated(PeerId),
}

/// Subscription Engine API — consumed by the Room Manager.
#[async_trait::async_trait]
pub trait SubscriptionEngineApi: Send + Sync {
    /// Full recompute for a room triggered by a topology change.
    async fn recompute_subscriptions(
        &self,
        room_id:  &RoomId,
        topology: &RoomTopology,
        trigger:  SubscriptionTrigger,
    ) -> SfuResult<()>;

    /// Partial update: layer config only (no relay stream changes).
    async fn update_layer_hint(
        &self,
        node_id:       &NodeId,
        subscriber_id: &PeerId,
        track_id:      &TrackId,
        new_layer:     LayerConfig,
    ) -> SfuResult<()>;
}

// ---------------------------------------------------------------------------
// Implementation
// ---------------------------------------------------------------------------

/// The Subscription Engine implementation.
pub struct SubscriptionEngine {
    state_store:    Arc<dyn ClusterStateStore>,
    policy_client:  Arc<PolicyClient>,
    relay_manager:  Arc<dyn RelayManagerApi>,

    /// gRPC client pool — one connection per SFU node.
    sfu_pool: Arc<SfuNodeClientPool>,

    /// Per-subscriber current plan cache: `(room_id, peer_id) → plan`.
    plan_cache: Arc<Mutex<HashMap<(RoomId, PeerId), SubscriptionPlan>>>,

    /// Per-room active relay demand matrix.
    relay_demand: Arc<Mutex<HashMap<RoomId, RelayDemandMatrix>>>,

    /// Plan version tracker — monotone per (room, subscriber).
    version_tracker: Arc<VersionTracker>,
}

impl SubscriptionEngine {
    pub fn new(
        state_store:   Arc<dyn ClusterStateStore>,
        policy_client: Arc<PolicyClient>,
        relay_manager: Arc<dyn RelayManagerApi>,
        sfu_pool:      Arc<SfuNodeClientPool>,
    ) -> Self {
        Self {
            state_store,
            policy_client,
            relay_manager,
            sfu_pool,
            plan_cache:      Arc::new(Mutex::new(HashMap::new())),
            relay_demand:    Arc::new(Mutex::new(HashMap::new())),
            version_tracker: Arc::new(VersionTracker::new()),
        }
    }

    /// Spawn the background Raft commit listener.
    ///
    /// Subscribes to all Raft commit events and calls `recompute_subscriptions`
    /// for every room-affecting commit. Events within a 5 ms window are
    /// coalesced to reduce redundant recomputes during rapid join sequences.
    ///
    /// Call this once after constructing the engine.
    pub fn spawn_commit_listener(self: Arc<Self>) {
        let engine = Arc::clone(&self);
        tokio::spawn(async move {
            engine.run_commit_listener().await;
        });
    }

    async fn run_commit_listener(&self) {
        const BATCH_WINDOW: Duration = Duration::from_millis(5);
        let mut rx = self.state_store.subscribe_commits();

        loop {
            // Wait for the first commit event.
            let first = match rx.recv().await {
                Ok(ev) => ev,
                Err(broadcast::error::RecvError::Lagged(n)) => {
                    tracing::warn!(
                        skipped = n,
                        "SE commit listener lagged — resubscribing and catching up"
                    );
                    rx = self.state_store.subscribe_commits();
                    continue;
                }
                Err(broadcast::error::RecvError::Closed) => {
                    tracing::error!("SE commit listener: broadcast channel closed — stopping");
                    return;
                }
            };

            // Coalesce additional events within the batch window.
            let mut events = vec![first];
            let deadline = time::Instant::now() + BATCH_WINDOW;
            loop {
                match time::timeout_at(deadline, rx.recv()).await {
                    Ok(Ok(ev)) => events.push(ev),
                    _ => break,
                }
            }

            self.handle_commit_batch(events).await;
        }
    }

    /// Handle a coalesced batch of Raft commit events, grouped by room.
    async fn handle_commit_batch(&self, events: Vec<RaftCommitEvent>) {
        // Group by room_id, keeping the latest topology per room (highest version).
        let mut room_updates: HashMap<RoomId, (RoomTopology, SubscriptionTrigger)> =
            HashMap::new();

        for ev in events {
            let Some(trigger) = commit_to_trigger(&ev.command) else { continue };
            let Some(room_id) = room_id_from_commit(&ev.command) else { continue };
            let Some(topology) = ev.topology else { continue };

            match room_updates.get(&room_id) {
                Some((existing, _)) if existing.version >= topology.version => {}
                _ => {
                    room_updates.insert(room_id, (topology, trigger));
                }
            }
        }

        for (room_id, (topology, trigger)) in room_updates {
            if let Err(e) = self
                .recompute_subscriptions(&room_id, &topology, trigger)
                .await
            {
                tracing::error!(%room_id, error = %e, "SE: recompute_subscriptions failed");
            }
        }
    }

    // -------------------------------------------------------------------------
    // Affected subscriber determination
    // -------------------------------------------------------------------------

    fn affected_subscribers(
        trigger:  &SubscriptionTrigger,
        topology: &RoomTopology,
    ) -> Vec<PeerId> {
        match trigger {
            SubscriptionTrigger::ParticipantJoined(_)
            | SubscriptionTrigger::TrackAdded(_)
            | SubscriptionTrigger::TrackRemoved(_) => {
                topology.participants.keys().cloned().collect()
            }
            SubscriptionTrigger::ParticipantLeft(departed) => topology
                .participants
                .keys()
                .filter(|p| *p != departed)
                .cloned()
                .collect(),
            SubscriptionTrigger::ParticipantMigrated(peer_id)
            | SubscriptionTrigger::ManualChange(peer_id) => {
                vec![peer_id.clone()]
            }
        }
    }

    // -------------------------------------------------------------------------
    // PolicyContext builder
    // -------------------------------------------------------------------------

    fn build_policy_context(&self, topology: &RoomTopology) -> PolicyContext {
        let cluster = self.state_store.get_cluster_snapshot();
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;

        let participants: Vec<ParticipantInfo> = topology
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
            .collect();

        PolicyContext {
            cluster,
            room: RoomState {
                room_id:     topology.room_id.clone(),
                config:      RoomConfig::default(),
                participants,
                relay_edges: topology.relay_graph.clone(),
                version:     topology.version,
            },
            config:            HashMap::new(),
            timestamp_unix_ms: now_ms,
        }
    }

    // -------------------------------------------------------------------------
    // Relay stream reconciliation
    // -------------------------------------------------------------------------

    async fn reconcile_relay_streams(
        &self,
        room_id:    &RoomId,
        new_demand: RelayDemandMatrix,
        topology:   &RoomTopology,
    ) -> SfuResult<()> {
        let mut demand_map = self.relay_demand.lock().await;
        let old_demand = demand_map.get(room_id).cloned().unwrap_or_default();

        let relay_diff = compute_relay_diff(&old_demand, &new_demand);

        if relay_diff.is_empty() {
            demand_map.insert(room_id.clone(), new_demand);
            return Ok(());
        }

        // Open new relay streams.
        for (pair, ssrc) in &relay_diff.to_open {
            tracing::debug!(
                pub_node = %pair.publisher_node,
                sub_node = %pair.subscriber_node,
                ssrc,
                "SE: opening relay stream"
            );
            // Resolve the actual publisher peer for this SSRC from topology.
            let publisher_peer = find_publisher_peer(topology, *ssrc)
                .unwrap_or_else(|| PeerId(format!("relay-{ssrc}")));

            if let Err(e) = self
                .relay_manager
                .open_relay_stream(&pair.subscriber_node, *ssrc, &publisher_peer)
                .await
            {
                tracing::warn!(
                    pub_node = %pair.publisher_node,
                    sub_node = %pair.subscriber_node,
                    ssrc,
                    error = %e,
                    "SE: failed to open relay stream"
                );
            }
        }

        // Close removed relay streams.
        for (pair, ssrc) in &relay_diff.to_close {
            tracing::debug!(
                pub_node = %pair.publisher_node,
                sub_node = %pair.subscriber_node,
                ssrc,
                "SE: closing relay stream"
            );
            if let Err(e) = self
                .relay_manager
                .close_relay_stream(&pair.publisher_node, *ssrc)
                .await
            {
                tracing::warn!(
                    pub_node = %pair.publisher_node,
                    sub_node = %pair.subscriber_node,
                    ssrc,
                    error = %e,
                    "SE: failed to close relay stream — will be cleaned by GC"
                );
            }
        }

        demand_map.insert(room_id.clone(), new_demand);
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// SubscriptionEngineApi implementation
// ---------------------------------------------------------------------------

#[async_trait::async_trait]
impl SubscriptionEngineApi for SubscriptionEngine {
    /// Full recompute for a room triggered by a topology change.
    ///
    /// ## Flow
    /// 1. Determine affected subscribers from trigger type.
    /// 2. Call `SubscriptionPolicy` per subscriber.
    /// 3. Diff new plan against cached plan; update cache.
    /// 4. Aggregate all plans into per-node `SubscriptionTable`s.
    /// 5. Push tables to SFU nodes via `SfuNodeControl::SetSubscriptionTable` gRPC.
    /// 6. Compute relay demand diff → open/close relay streams.
    async fn recompute_subscriptions(
        &self,
        room_id:  &RoomId,
        topology: &RoomTopology,
        trigger:  SubscriptionTrigger,
    ) -> SfuResult<()> {
        tracing::info!(
            %room_id,
            version = topology.version,
            ?trigger,
            "SE: recomputing subscriptions"
        );

        let affected = Self::affected_subscribers(&trigger, topology);
        if affected.is_empty() {
            tracing::debug!(%room_id, "SE: no affected subscribers");
            return Ok(());
        }

        let context = self.build_policy_context(topology);

        // ── Step 2: Compute new plans via SubscriptionPolicy ────────────────
        let mut computed_plans: Vec<SubscriptionPlan> = Vec::with_capacity(affected.len());

        for subscriber_id in &affected {
            let version = self
                .version_tracker
                .next_version(room_id, subscriber_id, topology.version);

            match self
                .policy_client
                .compute_subscriptions(&context, subscriber_id)
                .await
            {
                Ok(mut plan) => {
                    plan.version = version;
                    computed_plans.push(plan);
                }
                Err(e) => {
                    tracing::warn!(
                        %room_id,
                        %subscriber_id,
                        error = %e,
                        "SE: SubscriptionPolicy failed — retaining existing plan"
                    );
                    // Keep the existing plan (subscriber continues receiving the
                    // same tracks they had before).
                    let cache = self.plan_cache.lock().await;
                    if let Some(existing) =
                        cache.get(&(room_id.clone(), subscriber_id.clone()))
                    {
                        computed_plans.push(existing.clone());
                    }
                }
            }
        }

        // ── Step 3: Diff and update plan cache ──────────────────────────────
        {
            let mut cache = self.plan_cache.lock().await;
            for new_plan in &computed_plans {
                let key = (room_id.clone(), new_plan.subscriber_id.clone());
                let old = cache.get(&key);
                let plan_diff = diff::compute_diff(old, new_plan);

                if !plan_diff.is_empty() {
                    tracing::debug!(
                        %room_id,
                        subscriber_id = %new_plan.subscriber_id,
                        added    = plan_diff.added.len(),
                        removed  = plan_diff.removed.len(),
                        modified = plan_diff.modified.len(),
                        "SE: plan diff"
                    );
                }

                cache.insert(key, new_plan.clone());
            }
        }

        // ── Step 4: Aggregate into per-node SubscriptionTables ──────────────
        // Gather the full plan set (all subscribers, not just affected) to
        // build correct per-node tables.
        let all_plans: Vec<SubscriptionPlan> = {
            let cache = self.plan_cache.lock().await;
            topology
                .participants
                .keys()
                .filter_map(|pid| cache.get(&(room_id.clone(), pid.clone())).cloned())
                .collect()
        };

        let tables = plan::aggregate_to_tables(&all_plans, topology, topology.version);

        // ── Step 5: Push to SFU nodes ────────────────────────────────────────
        for (node_id, table) in &tables {
            match self.sfu_pool.get_or_connect(node_id).await {
                Ok(client) => {
                    use crate::control::subscription_engine::push::push_with_retry;
                    match push_with_retry(&client, node_id, table).await {
                        Ok(resp) if resp.was_stale => {
                            tracing::debug!(
                                %room_id, %node_id,
                                version = table.version,
                                "SE: push stale (node already newer)"
                            );
                        }
                        Ok(_) => {
                            tracing::debug!(%room_id, %node_id, version = table.version,
                                "SE: SubscriptionTable pushed");
                        }
                        Err(e) => {
                            tracing::warn!(%room_id, %node_id, error = %e,
                                "SE: push_with_retry failed");
                        }
                    }
                }
                Err(e) => {
                    tracing::warn!(%room_id, %node_id, error = %e,
                        "SE: no gRPC client for node — skipping push");
                }
            }
        }

        // Step 6: Relay demand reconciliation
        let new_demand = compute_relay_demand(&all_plans, topology);
        self.reconcile_relay_streams(room_id, new_demand, topology).await?;

        tracing::info!(
            %room_id,
            affected_subscribers = affected.len(),
            sfu_nodes_updated = tables.len(),
            "SE: recompute complete"
        );

        Ok(())
    }

    /// Partial layer-hint update — no relay stream changes.
    ///
    /// Modifies only the `LayerConfig` for the given (subscriber, track) pair
    /// in the plan cache. The next full recompute will pick up the new layer.
    ///
    /// TODO(p2): push `update_layer_config` to SFU node immediately.
    /// Currently the layer hint is stored in the plan cache and applied on the
    /// next full recompute.  For sub-second latency without a full recompute,
    /// call `sfu_pool.get_or_connect(node_id).await?.update_layer_config(...)` here
    /// after the plan cache write succeeds.
    async fn update_layer_hint(
        &self,
        node_id:       &NodeId,
        subscriber_id: &PeerId,
        track_id:      &TrackId,
        new_layer:     LayerConfig,
    ) -> SfuResult<()> {
        tracing::debug!(
            %subscriber_id,
            %track_id,
            spatial  = new_layer.spatial,
            temporal = new_layer.temporal,
            "SE: update_layer_hint"
        );

        // Update the plan cache so the next BWE-triggered recompute applies
        // the requested layer override.
        //
        // Note: An immediate-effect path (UpdateLayerConfig gRPC) requires
        // the track's SSRC, which is stored in the room topology's TrackInfo
        // but not in SubscriptionEntry. A future improvement can thread the
        // topology reference through here to look up the SSRC and make the
        // gRPC call inline.
        let mut updated = false;
        {
            let mut cache = self.plan_cache.lock().await;
            for plan in cache.values_mut() {
                if &plan.subscriber_id == subscriber_id {
                    for entry in plan.entries.iter_mut() {
                        if &entry.track_id == track_id {
                            entry.max_layer = new_layer;
                            updated = true;
                        }
                    }
                }
            }
        }

        if !updated {
            tracing::debug!(
                %subscriber_id,
                %track_id,
                "SE: update_layer_hint — no matching plan entry found (late arrival?)"
            );
        }

        // Suppress unused variable warning for node_id (used when SSRC path is added).
        let _ = node_id;
        Ok(())
    }
}


// ---------------------------------------------------------------------------
// Relay renewal background worker
// ---------------------------------------------------------------------------

/// Spawn a background task that renews active relay streams every 10 s.
///
/// This prevents the SFU node's auto-close timer (20 s) from firing on
/// correctly established streams and also serves as the safety GC: on every
/// renewal cycle the current demand matrix is the ground truth, so any stream
/// not in the matrix will have already been closed by the diff algorithm.
pub fn spawn_relay_renewal(
    engine:        Arc<SubscriptionEngine>,
    relay_manager: Arc<dyn RelayManagerApi>,
) {
    tokio::spawn(async move {
        let mut interval = time::interval(Duration::from_secs(10));
        interval.tick().await; // skip immediate first tick

        loop {
            interval.tick().await;

            let demand_map = engine.relay_demand.lock().await;
            for demand in demand_map.values() {
                for (pair, ssrcs) in &demand.entries {
                    let ssrc_list: Vec<u32> = ssrcs.iter().copied().collect();
                    if let Err(e) = relay_manager
                        .renew_relay_streams(&pair.subscriber_node, &ssrc_list)
                        .await
                    {
                        tracing::warn!(
                            sub_node = %pair.subscriber_node,
                            error = %e,
                            "SE: relay renewal failed"
                        );
                    }
                }
            }
        }
    });
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Extract the primary `RoomId` from a Raft command, if applicable.
fn room_id_from_commit(cmd: &RaftCommand) -> Option<RoomId> {
    match cmd {
        RaftCommand::PlaceParticipant { room_id, .. }
        | RaftCommand::EvictParticipant { room_id, .. }
        | RaftCommand::CreateRoom { room_id, .. }
        | RaftCommand::DestroyRoom { room_id } => Some(room_id.clone()),
        // Node registration / failure: handled separately by the Room Manager.
        _ => None,
    }
}

/// Map a committed Raft command to the `SubscriptionTrigger` it should fire.
fn commit_to_trigger(cmd: &RaftCommand) -> Option<SubscriptionTrigger> {
    match cmd {
        RaftCommand::PlaceParticipant { peer_id, .. } => {
            Some(SubscriptionTrigger::ParticipantJoined(peer_id.clone()))
        }
        RaftCommand::EvictParticipant { peer_id, .. } => {
            Some(SubscriptionTrigger::ParticipantLeft(peer_id.clone()))
        }
        // CreateRoom / DestroyRoom do not require a subscription recompute.
        _ => None,
    }
}

/// Scan the room topology to find which peer publishes a given SSRC.
///
/// Returns `Some(PeerId)` if a publisher is found, `None` otherwise
/// (e.g., the SSRC belongs to a track that has already left the room).
fn find_publisher_peer(topology: &RoomTopology, ssrc: u32) -> Option<PeerId> {
    for ps in topology.participants.values() {
        for track in &ps.publisher_tracks {
            if track.ssrc == ssrc {
                return Some(ps.peer_id.clone());
            }
        }
    }
    None
}
