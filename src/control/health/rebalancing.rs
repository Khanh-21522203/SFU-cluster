//! Capacity-based rebalancing evaluator.
//!
//! Triggered when a node sustains CPU > 85% for a configurable window (default
//! 30 s). On trigger, the `RebalancingPolicy` is called to produce a migration
//! plan, which is executed by the `RoomManager::handle_rebalancing_needed`.
//!
//! ## Algorithm
//!
//! The evaluator maintains a **sliding window** of CPU observations per node.
//! Each observation is a `(instant, cpu_pct)` pair. The window is trimmed to
//! the last `window_duration` seconds before evaluating.
//!
//! A rebalancing wave is triggered when:
//! - The average CPU over the window **exceeds** `cpu_threshold` (default 85%).
//! - No rebalancing wave has been started for this node in the last
//!   `cooldown` period (default 60 s) — prevents oscillation.
//!
//! ## Wave pacing
//!
//! After the Room Manager accepts a rebalancing trigger, subsequent waves for
//! the same node are blocked for `cooldown`. The `RebalancingPolicy` controls
//! how many peers migrate per wave; the evaluator controls the inter-wave gap.
//!
//! See `docs/policy/framework.md § RebalancingPolicy`.

use crate::control::room_manager::RoomManagerApi;
use crate::state::ClusterStateStore;
use crate::types::*;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

/// Rebalancing trigger thresholds.
pub struct RebalancingConfig {
    /// CPU percentage above which a node is considered overloaded.
    pub cpu_threshold: f32,
    /// Bandwidth saturation threshold (egress, fraction of link capacity).
    pub bw_threshold_frac: f32,
    /// How long the CPU must stay above the threshold before triggering.
    pub window_duration: Duration,
    /// Minimum gap between successive rebalancing waves for the same node.
    pub cooldown: Duration,
}

impl Default for RebalancingConfig {
    fn default() -> Self {
        Self {
            cpu_threshold:     85.0,
            bw_threshold_frac: 0.9,
            window_duration:   Duration::from_secs(30),
            cooldown:          Duration::from_secs(60),
        }
    }
}

// ---------------------------------------------------------------------------
// Per-node capacity observation window
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct CpuObservation {
    at:      Instant,
    cpu_pct: f32,
}

#[derive(Debug)]
struct NodeWindow {
    observations: Vec<CpuObservation>,
    /// When the last rebalancing wave was dispatched for this node.
    last_triggered: Option<Instant>,
}

impl NodeWindow {
    fn new() -> Self {
        Self {
            observations:   Vec::new(),
            last_triggered: None,
        }
    }

    /// Add a new CPU observation, pruning old ones outside the window.
    fn push(&mut self, cpu_pct: f32, window: Duration) {
        let now = Instant::now();
        self.observations.push(CpuObservation { at: now, cpu_pct });
        // Prune observations older than `window`.
        self.observations.retain(|o| now - o.at <= window);
    }

    /// Average CPU over the current window. Returns `None` if no observations.
    fn avg_cpu(&self) -> Option<f32> {
        if self.observations.is_empty() {
            return None;
        }
        let sum: f32 = self.observations.iter().map(|o| o.cpu_pct).sum();
        Some(sum / self.observations.len() as f32)
    }

    /// True if we have enough observations to span the full window duration.
    fn window_filled(&self, window: Duration) -> bool {
        if self.observations.len() < 2 {
            return false;
        }
        let oldest = self.observations.first().unwrap().at;
        oldest.elapsed() >= window
    }

    /// True if we are in the cooldown period after the last triggered wave.
    fn in_cooldown(&self, cooldown: Duration) -> bool {
        self.last_triggered
            .map(|t| t.elapsed() < cooldown)
            .unwrap_or(false)
    }
}

// ---------------------------------------------------------------------------
// RebalancingEvaluator
// ---------------------------------------------------------------------------

/// Evaluates per-node capacity snapshots and triggers rebalancing waves.
pub struct RebalancingEvaluator {
    config:      RebalancingConfig,
    state_store: Arc<dyn ClusterStateStore>,
    /// Per-node CPU observation windows.
    windows:     Mutex<HashMap<NodeId, NodeWindow>>,
}

impl RebalancingEvaluator {
    pub fn new(state_store: Arc<dyn ClusterStateStore>) -> Self {
        Self {
            config:      RebalancingConfig::default(),
            state_store,
            windows:     Mutex::new(HashMap::new()),
        }
    }

    pub fn with_config(state_store: Arc<dyn ClusterStateStore>, config: RebalancingConfig) -> Self {
        Self {
            config,
            state_store,
            windows: Mutex::new(HashMap::new()),
        }
    }

    /// Ingest a capacity snapshot for a node and evaluate rebalancing.
    ///
    /// Called by the NHM every time a heartbeat is recorded.
    pub async fn observe_capacity(
        &self,
        capacity:     &NodeCapacity,
        room_manager: &dyn RoomManagerApi,
    ) {
        let should_trigger = {
            let mut windows = self.windows.lock().expect("rebalancing windows lock");
            let window = windows
                .entry(capacity.node_id.clone())
                .or_insert_with(NodeWindow::new);

            window.push(capacity.cpu_load_pct, self.config.window_duration);

            // Three conditions must all be true to trigger:
            // 1. Window has filled with enough observations.
            // 2. Average CPU exceeds threshold.
            // 3. Not in cooldown from a previous wave.
            let window_ready = window.window_filled(self.config.window_duration);
            let cpu_high = window
                .avg_cpu()
                .map(|avg| avg >= self.config.cpu_threshold)
                .unwrap_or(false);
            let not_cooling = !window.in_cooldown(self.config.cooldown);

            if window_ready && cpu_high && not_cooling {
                window.last_triggered = Some(Instant::now());
                true
            } else {
                false
            }
        };

        if should_trigger {
            self.fire_rebalancing_wave(&capacity.node_id, room_manager).await;
        }

        // Also check bandwidth saturation as a secondary trigger.
        if capacity.egress_bandwidth_gbps > 0.0 {
            self.check_bandwidth_saturation(capacity, room_manager).await;
        }
    }

    async fn fire_rebalancing_wave(
        &self,
        node_id:      &NodeId,
        room_manager: &dyn RoomManagerApi,
    ) {
        tracing::warn!(
            %node_id,
            cpu_threshold = self.config.cpu_threshold,
            window_secs   = self.config.window_duration.as_secs(),
            "RebalancingEvaluator: CPU threshold sustained — triggering wave"
        );

        if let Err(e) = room_manager.handle_rebalancing_needed(node_id).await {
            tracing::error!(
                %node_id,
                error = %e,
                "RebalancingEvaluator: handle_rebalancing_needed failed"
            );
        }

    }

    async fn check_bandwidth_saturation(
        &self,
        capacity:     &NodeCapacity,
        room_manager: &dyn RoomManagerApi,
    ) {
        // TODO(p2): fetch link capacity from NodeRegistration.
        // Add `link_capacity_gbps: f32` to `NodeRegistration` (Raft state),
        // populated from the node's config at startup.  Read it here via
        // `state_store.get_node_registration(node_id).await`.
        // Until then, hard-coded 10 Gbps safely under-triggers rebalancing.
        const LINK_CAPACITY_GBPS: f32 = 10.0;

        let utilisation = capacity.egress_bandwidth_gbps / LINK_CAPACITY_GBPS;
        if utilisation < self.config.bw_threshold_frac {
            return;
        }

        let should_trigger = {
            let mut windows = self.windows.lock().expect("rebalancing windows lock");
            let window = windows
                .entry(capacity.node_id.clone())
                .or_insert_with(NodeWindow::new);

            if window.in_cooldown(self.config.cooldown) {
                false
            } else {
                window.last_triggered = Some(Instant::now());
                true
            }
        };

        if should_trigger {
            tracing::warn!(
                node_id        = %capacity.node_id,
                utilisation_pct = utilisation * 100.0,
                "RebalancingEvaluator: bandwidth saturation — triggering wave"
            );

            if let Err(e) = room_manager
                .handle_rebalancing_needed(&capacity.node_id)
                .await
            {
                tracing::error!(
                    node_id = %capacity.node_id,
                    error   = %e,
                    "RebalancingEvaluator: bw-triggered rebalancing failed"
                );
            }
        }
    }

    /// Remove the observation window for a node (called when it is declared Dead
    /// so stale CPU history doesn't influence future re-registration).
    pub fn remove_node(&self, node_id: &NodeId) {
        let mut windows = self.windows.lock().expect("rebalancing windows lock");
        windows.remove(node_id);
    }
}
