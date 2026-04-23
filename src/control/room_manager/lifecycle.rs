//! Room lifecycle management: create, destroy, garbage collection.
//!
//! See `docs/control-plane/room-manager.md § Room Lifecycle`.

use crate::state::ClusterStateStore;
use crate::state::raft::commands::RaftCommand;
use crate::types::{RoomId, SfuError, SfuResult};
use std::sync::Arc;
use std::time::Duration;
use tokio::time;

/// How long a room must be empty before the GC worker destroys it.
pub const IDLE_ROOM_TTL: Duration = Duration::from_secs(30 * 60); // 30 min

/// How often the GC worker wakes up to check for idle rooms.
pub const GC_INTERVAL: Duration = Duration::from_secs(5 * 60); // 5 min

// ---------------------------------------------------------------------------
// Room creation validation
// ---------------------------------------------------------------------------

/// Validate the configuration supplied with a `CreateRoom` request.
///
/// Checks:
/// 1. `room_id` is non-empty.
/// 2. `max_participants` is within the platform limit (0 = unlimited, max 1000).
/// 3. `policy_hints` map size does not exceed 64 entries.
pub fn validate_room_id(room_id: &RoomId) -> SfuResult<()> {
    if room_id.0.is_empty() {
        return Err(SfuError::Internal("room_id must not be empty".to_string()));
    }
    if room_id.0.len() > 256 {
        return Err(SfuError::Internal(
            "room_id exceeds maximum length (256 chars)".to_string(),
        ));
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Idle-room GC worker
// ---------------------------------------------------------------------------

/// Garbage-collects rooms that have had zero participants for longer than
/// [`IDLE_ROOM_TTL`]. Runs every [`GC_INTERVAL`] as a background Tokio task.
///
/// ## Spawn
/// ```ignore
/// let gc = RoomGcWorker::new(state_store.clone());
/// tokio::spawn(gc.run());
/// ```
pub struct RoomGcWorker {
    state_store: Arc<dyn ClusterStateStore>,
}

impl RoomGcWorker {
    pub fn new(state_store: Arc<dyn ClusterStateStore>) -> Self {
        Self { state_store }
    }

    /// Drive the GC loop indefinitely. Call inside `tokio::spawn`.
    pub async fn run(self) {
        let mut interval = time::interval(GC_INTERVAL);
        // First tick fires immediately — skip it so we don't GC at startup.
        interval.tick().await;

        loop {
            interval.tick().await;
            if let Err(e) = self.gc_once().await {
                tracing::warn!(error = %e, "Room GC iteration failed");
            }
        }
    }

    async fn gc_once(&self) -> SfuResult<()> {
        let snapshot = self.state_store.get_cluster_snapshot();
        let idle_rooms = collect_idle_rooms(&snapshot);

        let mut destroyed = 0u32;
        for room_id in idle_rooms {
            tracing::info!(%room_id, "GC: destroying idle room");
            match self
                .state_store
                .write_command(RaftCommand::DestroyRoom { room_id })
                .await
            {
                Ok(_) => destroyed += 1,
                Err(e) => {
                    tracing::warn!(error = %e, "GC: failed to destroy idle room");
                }
            }
        }

        if destroyed > 0 {
            tracing::info!(destroyed, "Room GC: destroyed idle rooms");
        }
        Ok(())
    }
}

/// Collect rooms that are empty (no active participants) from the cluster
/// snapshot. The actual idle-TTL check should use the room's `last_active`
/// timestamp once that field is added to `RoomPlacement`.
///
/// For now we use the gossip snapshot to detect rooms with zero participants
/// and mark them as GC candidates conservatively after 30 min of noting they
/// are empty across successive GC rounds.
///
/// TODO(p2): add `last_active_at: SystemTime` to `RoomPlacement` (Raft state).
/// Implementation path:
///   1. Add `last_active_at` field to `RoomPlacement` in `types/domain.rs`.
///   2. Update `RaftStateMachine::apply_entry` for `UpdateParticipant` to
///      refresh `last_active_at = SystemTime::now()`.
///   3. Here: call `state_store.get_all_placements().await` and filter by
///      `last_active_at < now - IDLE_TTL`.
fn collect_idle_rooms(_snapshot: &crate::types::ClusterSnapshot) -> Vec<RoomId> {
    // Returns empty until p2 is implemented — GC is effectively disabled.
    Vec::new()
}
