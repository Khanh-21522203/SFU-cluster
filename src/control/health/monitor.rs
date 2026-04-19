//! Node Health Monitor — integrates SWIM gossip with heartbeat tracking.
//!
//! Failure detection timeline:
//! - 0 s:   Heartbeat missed
//! - 3 s:   Node marked SUSPECT (3 missed heartbeats at 1 s interval)
//! - 5 s:   Node marked DEAD (2 s additional without recovery)
//! - 5.x s: DeclareNodeFailed written to Raft
//!
//! See `docs/architecture.md § Failure Detection`.

use crate::types::*;

/// Node Health Monitor configuration.
pub struct NhmConfig {
    /// Expected heartbeat interval from each node.
    pub heartbeat_interval_ms:    u64,
    /// Number of missed heartbeats before marking Suspect.
    pub suspect_threshold:        u32,
    /// Time (ms) after Suspect before declaring Dead.
    pub dead_timeout_ms:          u64,
}

impl Default for NhmConfig {
    fn default() -> Self {
        Self {
            heartbeat_interval_ms: 1000,
            suspect_threshold:     3,
            dead_timeout_ms:       2000,
        }
    }
}

/// The Node Health Monitor.
pub struct NodeHealthMonitor {
    _config: NhmConfig,
    // TODO: Per-node heartbeat tracker (NodeId → last_seen_at)
    // TODO: Per-node health state (Alive / Suspect / Dead)
    // TODO: SWIM gossip integration (read SWIM member state)
    // TODO: Raft client for DeclareNodeFailed writes
    // TODO: Room Manager handle for triggering node failure handling
}

impl NodeHealthMonitor {
    pub fn new(config: NhmConfig) -> Self {
        Self { _config: config }
    }

    /// Start the health monitor loop.
    ///
    /// Runs every heartbeat_interval_ms:
    /// 1. Check each node's last heartbeat
    /// 2. Cross-reference with SWIM state
    /// 3. Transition Alive → Suspect → Dead as needed
    /// 4. On Dead: write DeclareNodeFailed to Raft, trigger Room Manager
    pub async fn run(&self) {
        // TODO: Implement health monitor loop
        todo!("Implement NHM run loop")
    }

    /// Record a heartbeat from a node.
    pub fn record_heartbeat(&self, _node_id: &NodeId) {
        // TODO: Update last_seen_at timestamp
        // TODO: If node was Suspect, transition back to Alive
    }
}
