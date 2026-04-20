//! Failure declaration flow — from SWIM Dead event to recovery completion.
//!
//! When SWIM declares a node Dead the `FailureDeclarationWorker`:
//!
//! 1. **Deduplicates** — multiple NHM instances may race to declare the same
//!    node. The Raft write serialises them; only the first writer's log entry
//!    is canonical. Subsequent attempts receive `Noop` or a new log index but
//!    the state machine is idempotent via overwrite-only `failures` map.
//! 2. **Writes `DeclareNodeFailed` to Raft** — linearisable audit record with
//!    `detected_at_ms`, `declared_by`, and `rooms_affected`.
//! 3. **Notifies the Room Manager** — triggers ICE restart batch for all
//!    affected peers. Target: all ICE restart signals sent within **3 seconds**
//!    of the declaration.
//!
//! ## Metrics
//! - `sfu_node_failures_total` counter (TODO: wire to metrics crate)
//! - `sfu_ice_restart_ms` histogram — latency from declaration to last signal
//!
//! See `docs/control-plane/room-manager.md § Failure Recovery`.

use crate::control::room_manager::RoomManagerApi;
use crate::state::ClusterStateStore;
use crate::state::raft::commands::{RaftCommand, RaftOutcome};
use crate::types::*;

use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

// ---------------------------------------------------------------------------
// FailureDeclarationWorker
// ---------------------------------------------------------------------------

/// Handles the full failure declaration pipeline for a single dead node.
///
/// Thread-safe; held as `Arc<FailureDeclarationWorker>` by the NHM so
/// concurrent death events for different nodes can be handled in parallel.
pub struct FailureDeclarationWorker {
    state_store:   Arc<dyn ClusterStateStore>,
    room_manager:  Arc<dyn RoomManagerApi>,
    /// Which NHM instance we are (written into `declared_by` field).
    local_node_id: NodeId,
    /// Tracks which nodes we have already declared Dead (in this process
    /// lifetime) to avoid duplicate Raft writes on re-election / restart.
    declared:      Mutex<HashSet<NodeId>>,
}

impl FailureDeclarationWorker {
    pub fn new(
        state_store:   Arc<dyn ClusterStateStore>,
        room_manager:  Arc<dyn RoomManagerApi>,
        local_node_id: NodeId,
    ) -> Self {
        Self {
            state_store,
            room_manager,
            local_node_id,
            declared: Mutex::new(HashSet::new()),
        }
    }

    /// Handle a confirmed Dead declaration for `node_id`.
    ///
    /// Safe to call concurrently for different nodes. For the same node, the
    /// in-process deduplication guard prevents double Raft writes from this
    /// instance; across instances, the Raft state machine is idempotent.
    pub async fn declare_failed(&self, node_id: &NodeId, rooms_affected: Vec<RoomId>) {
        // In-process deduplication.
        {
            let mut declared = self.declared.lock().expect("failure declared lock");
            if !declared.insert(node_id.clone()) {
                tracing::debug!(
                    %node_id,
                    "FailureDeclarationWorker: already declared — skipping duplicate"
                );
                return;
            }
        }

        let start = Instant::now();
        let detected_at_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;

        tracing::warn!(
            %node_id,
            rooms = rooms_affected.len(),
            "NHM: declaring node failed"
        );

        // ── 1. Write DeclareNodeFailed to Raft ───────────────────────────────
        let raft_result = self
            .state_store
            .write_command(RaftCommand::DeclareNodeFailed {
                node_id:        node_id.clone(),
                detected_at_ms,
                declared_by:    self.local_node_id.clone(),
                rooms_affected: rooms_affected.clone(),
            })
            .await;

        match raft_result {
            Ok(resp) => {
                tracing::info!(
                    %node_id,
                    log_index = resp.log_index,
                    "NHM: DeclareNodeFailed committed to Raft"
                );
            }
            Err(e) => {
                // Non-fatal: even if our Raft write fails (e.g. we are not the
                // leader), another NHM instance will succeed. We still proceed
                // with room recovery using the information we have locally.
                tracing::error!(
                    %node_id,
                    error = %e,
                    "NHM: DeclareNodeFailed Raft write failed — continuing with local recovery"
                );
            }
        }

        // ── 2. Notify Room Manager → triggers ICE restarts ───────────────────
        // The Room Manager handles the per-room recovery loop. We do this in
        // parallel for speed (target: < 3 s total to signal all ICE restarts).
        if let Err(e) = self.room_manager.handle_node_failed(node_id).await {
            tracing::error!(
                %node_id,
                error = %e,
                "NHM: handle_node_failed returned error"
            );
        }

        let elapsed = start.elapsed();
        tracing::info!(
            %node_id,
            elapsed_ms = elapsed.as_millis(),
            "NHM: failure declaration and recovery handoff complete"
        );

        // TODO: metrics::SFU_NODE_FAILURES_TOTAL.inc();
        // TODO: metrics::SFU_ICE_RESTART_MS.observe(elapsed.as_millis() as f64);

        if elapsed.as_secs() > 3 {
            tracing::warn!(
                %node_id,
                elapsed_ms = elapsed.as_millis(),
                "NHM: missed 3 s ICE restart target"
            );
        }
    }

    /// Remove a node from the declared-set, allowing re-declaration if SWIM
    /// detects it Dead again after it was re-registered (e.g. node restarted).
    pub fn reset_node(&self, node_id: &NodeId) {
        let mut declared = self.declared.lock().expect("failure declared lock");
        declared.remove(node_id);
        tracing::debug!(%node_id, "NHM: failure record cleared (node may have restarted)");
    }
}
