//! Node Health Monitor — consumes SWIM death events and drives the
//! Alive → Suspect → Dead state machine for the control plane.
//!
//! ## Integration with SWIM
//!
//! The SWIM daemon already performs the Alive/Suspect/Dead transitions
//! internally (via its suspicion reaper) and sends confirmed Dead events on
//! the `mpsc::Receiver<NodeId>` returned from `SwimDaemon::new()`.
//!
//! The NHM's job is to:
//! 1. Consume those death events.
//! 2. Write `DeclareNodeFailed` to Raft (linearizable audit record).
//! 3. Hand off to the `RoomManager` via `handle_node_failed`.
//! 4. Update the cluster snapshot so the gossip hot tier reflects the new
//!    `NodeHealth::Dead` state.
//! 5. Check node capacity every 30 s for rebalancing triggers.
//!
//! The NHM does **not** re-implement SWIM probe logic — SWIM already handles
//! packet-level failure detection. The NHM only acts on confirmed Dead events.
//!
//! ## Heartbeat recording
//!
//! SFU nodes send a heartbeat + capacity update every 1 s via gRPC to the
//! control plane. The NHM records the timestamp and updates the gossip cache.
//! A missed heartbeat does not immediately trigger a Dead event — SWIM probing
//! is the authoritative failure detector. Heartbeats are used to update the
//! `NodeCapacity` gossip entry and detect capacity thresholds for rebalancing.
//!
//! See `docs/architecture.md § Node Health State Machine`.

use crate::control::health::failure::FailureDeclarationWorker;
use crate::control::health::rebalancing::RebalancingEvaluator;
use crate::control::room_manager::RoomManagerApi;
use crate::state::gossip::cache::GossipCache;
use crate::state::gossip::entry::GossipEntry;
use crate::state::ClusterStateStore;
use crate::state::raft::commands::RaftCommand; // used by FailureDeclarationWorker (indirect dep)
#[allow(unused_imports)]
use crate::types::*;
use crate::rpc::policy_proto;
use prost::Message;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::mpsc;
use tokio::time;

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

/// Node Health Monitor configuration.
pub struct NhmConfig {
    /// Expected heartbeat interval from each SFU node.
    pub heartbeat_interval_ms: u64,
    /// After how many missed heartbeats do we escalate to the rebalancing
    /// evaluator. Note: Dead declarations come from SWIM, not missed heartbeats.
    pub missed_hb_threshold: u32,
    /// How often the NHM polls for capacity-based rebalancing triggers.
    pub rebalancing_poll_interval: Duration,
}

impl Default for NhmConfig {
    fn default() -> Self {
        Self {
            heartbeat_interval_ms:     1_000,
            missed_hb_threshold:       3,
            rebalancing_poll_interval: Duration::from_secs(30),
        }
    }
}

// ---------------------------------------------------------------------------
// Per-node heartbeat record
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct NodeHeartbeatRecord {
    /// Last successful heartbeat from this node.
    last_seen: Instant,
    /// Latest capacity snapshot reported in the heartbeat.
    capacity:  NodeCapacity,
    /// Number of consecutive missed heartbeats.
    missed:    u32,
}

// ---------------------------------------------------------------------------
// NodeHealthMonitor
// ---------------------------------------------------------------------------

/// The Node Health Monitor.
///
/// ## Usage
///
/// ```ignore
/// let nhm = NodeHealthMonitor::new(config, state_store, room_manager);
/// nhm.wire_swim_deaths(death_rx);   // feed SWIM death events in
/// tokio::spawn(nhm.run());
/// ```
pub struct NodeHealthMonitor {
    config:        NhmConfig,
    state_store:   Arc<dyn ClusterStateStore>,
    room_manager:  Arc<dyn RoomManagerApi>,
    local_node_id: NodeId,

    /// Per-node heartbeat records. Updated by `record_heartbeat`.
    heartbeats: Mutex<HashMap<NodeId, NodeHeartbeatRecord>>,

    /// SWIM death notifications. Set by `wire_swim_deaths`.
    death_rx: Mutex<Option<mpsc::Receiver<NodeId>>>,

    /// Rebalancing evaluator driven by capacity snapshots.
    rebalancing: Arc<RebalancingEvaluator>,

    /// Failure declaration worker — deduplicates Raft writes after SWIM death.
    failure_worker: Arc<FailureDeclarationWorker>,
}

impl NodeHealthMonitor {
    pub fn new(
        config:        NhmConfig,
        state_store:   Arc<dyn ClusterStateStore>,
        room_manager:  Arc<dyn RoomManagerApi>,
        local_node_id: NodeId,
    ) -> Arc<Self> {
        let rebalancing     = Arc::new(RebalancingEvaluator::new(Arc::clone(&state_store)));
        let failure_worker  = Arc::new(FailureDeclarationWorker::new(
            Arc::clone(&state_store),
            Arc::clone(&room_manager),
            local_node_id.clone(),
        ));

        Arc::new(Self {
            config,
            state_store,
            room_manager,
            local_node_id,
            heartbeats:     Mutex::new(HashMap::new()),
            death_rx:       Mutex::new(None),
            rebalancing,
            failure_worker,
        })
    }

    /// Wire in the SWIM death notification channel.
    ///
    /// Must be called before `run()`. The `death_rx` is the receiver side
    /// returned from `SwimDaemon::new()`.
    pub fn wire_swim_deaths(&self, rx: mpsc::Receiver<NodeId>) {
        *self.death_rx.lock().expect("nhm death_rx lock") = Some(rx);
    }

    // -------------------------------------------------------------------------
    // Main loop
    // -------------------------------------------------------------------------

    /// Run the NHM loop indefinitely. Spawn inside `tokio::spawn`.
    ///
    /// The loop multiplexes:
    /// 1. SWIM death events → failure declaration.
    /// 2. Periodic rebalancing poll → capacity threshold checks.
    /// 3. Heartbeat staleness scan → gossip health update.
    pub async fn run(self: Arc<Self>) {
        // Pull the death_rx out of the Option. If not wired, log and use a stub
        // channel that never fires.
        let mut death_rx = {
            let mut guard = self.death_rx.lock().expect("nhm death_rx lock");
            guard.take().unwrap_or_else(|| {
                tracing::warn!("NHM: SWIM death channel not wired — running without live death events");
                let (_, rx) = mpsc::channel(1);
                rx
            })
        };

        let mut rebalance_ticker = time::interval(self.config.rebalancing_poll_interval);
        rebalance_ticker.tick().await; // skip immediate tick

        let mut hb_scan_ticker = time::interval(Duration::from_secs(5));
        hb_scan_ticker.tick().await;

        loop {
            tokio::select! {
                // SWIM declared a node Dead — handle failure immediately.
                Some(dead_node) = death_rx.recv() => {
                    tracing::warn!(node_id = %dead_node, "NHM: SWIM declared node Dead");
                    let fw = Arc::clone(&self.failure_worker);
                    let s  = Arc::clone(&self);
                    tokio::spawn(async move {
                        s.on_node_dead(&dead_node, &fw).await;
                    });
                }

                // Periodic rebalancing evaluation.
                _ = rebalance_ticker.tick() => {
                    let s = Arc::clone(&self);
                    tokio::spawn(async move {
                        s.poll_rebalancing().await;
                    });
                }

                // Heartbeat staleness scan — update gossip health entries.
                _ = hb_scan_ticker.tick() => {
                    self.scan_heartbeat_staleness();
                }
            }
        }
    }

    // -------------------------------------------------------------------------
    // Failure path
    // -------------------------------------------------------------------------

    async fn on_node_dead(
        &self,
        node_id:        &NodeId,
        failure_worker: &FailureDeclarationWorker,
    ) {
        // Use the RoomManager's topology tracker to collect affected rooms.
        // This is the canonical source of truth for which rooms are pinned
        // to a given node in this process.
        let rooms_affected = self.room_manager.rooms_on_node(node_id);

        tracing::info!(
            %node_id,
            rooms = rooms_affected.len(),
            "NHM: collecting affected rooms for dead node"
        );

        failure_worker
            .declare_failed(node_id, rooms_affected)
            .await;
    }

    // -------------------------------------------------------------------------
    // Rebalancing poll
    // -------------------------------------------------------------------------

    async fn poll_rebalancing(&self) {
        // Read capacity directly from the heartbeat record map (populated on every
        // gRPC heartbeat from each SFU node) rather than from the gossip cache so
        // the RebalancingEvaluator's CPU-observation sliding window actually fills
        // up over time and can trigger waves.
        let snapshots: Vec<NodeCapacity> = {
            let hb = self.heartbeats.lock().expect("nhm heartbeats lock");
            hb.values()
                .filter(|r| r.capacity.health == NodeHealth::Alive)
                .map(|r| r.capacity.clone())
                .collect()
        };

        for cap in &snapshots {
            self.rebalancing
                .observe_capacity(cap, &*self.room_manager)
                .await;
        }

        tracing::trace!(
            nodes = snapshots.len(),
            "NHM: rebalancing poll complete"
        );
    }

    // -------------------------------------------------------------------------
    // Heartbeat tracking
    // -------------------------------------------------------------------------

    /// Record a heartbeat + capacity update from an SFU node.
    ///
    /// Called by the control-plane gRPC server on every heartbeat RPC.
    pub fn record_heartbeat(&self, capacity: NodeCapacity) {
        let mut hb = self.heartbeats.lock().expect("nhm heartbeats lock");
        let entry = hb.entry(capacity.node_id.clone()).or_insert_with(|| {
            NodeHeartbeatRecord {
                last_seen: Instant::now(),
                capacity:  capacity.clone(),
                missed:    0,
            }
        });
        entry.last_seen = Instant::now();
        entry.capacity  = capacity;
        entry.missed    = 0;
    }

    /// Scan for nodes with stale heartbeats and update their gossip health entry.
    ///
    /// A stale heartbeat does **not** directly cause a Dead declaration — that
    /// is SWIM's job. This only updates the `NodeCapacity.health` field in the
    /// gossip hot tier so the placement policy sees the degraded health.
    fn scan_heartbeat_staleness(&self) {
        let hb_ttl = Duration::from_millis(
            self.config.heartbeat_interval_ms * self.config.missed_hb_threshold as u64,
        );

        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;

        let mut hb = self.heartbeats.lock().expect("nhm heartbeats lock");
        for record in hb.values_mut() {
            if record.last_seen.elapsed() > hb_ttl {
                record.missed += 1;
                tracing::debug!(
                    node_id = %record.capacity.node_id,
                    missed  = record.missed,
                    "NHM: heartbeat stale — marking Suspect in gossip"
                );

                // Update gossip entry so the placement policy avoids this node.
                let mut cap = record.capacity.clone();
                cap.health = NodeHealth::Suspect;
                cap.reported_at_unix_ms = now_ms;

                // Encode with prost (same format used by GossipCache::publish_node_capacity).
                let proto_cap = policy_proto::NodeCapacity {
                    node_id:               cap.node_id.0.clone(),
                    region:                cap.region.clone(),
                    data_center:           cap.data_center.clone(),
                    cpu_load_pct:          cap.cpu_load_pct,
                    active_streams:        cap.active_streams,
                    egress_bandwidth_gbps: cap.egress_bandwidth_gbps,
                    active_rooms:          cap.active_rooms,
                    active_peers:          cap.active_peers,
                    health:                policy_proto::NodeHealth::Suspect as i32,
                    estimated_rtt_ms:      0.0,
                };
                let bytes = proto_cap.encode_to_vec();
                let key   = format!("node/capacity/{}", cap.node_id.0);

                self.state_store.publish_gossip(
                    &key,
                    GossipEntry::new(
                        key.clone(),
                        bytes,
                        now_ms as u64,        // use timestamp as monotone version
                        now_ms,
                        self.local_node_id.clone(),
                        Duration::from_secs(10), // TTL
                    ),
                );
            }
        }
    }
}
