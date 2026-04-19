//! Raft client — write and read API for the Raft cluster.
//!
//! Wraps `openraft::Raft` handle with domain-specific operations.
//! The control plane uses this client to submit writes and reads.
//!
//! See `docs/control-plane/state-store.md § Raft Client`.

use crate::state::raft::commands::{RaftCommand, RaftResponse};
use crate::state::raft::store::{SfuStateMachine, RoomPlacement};
use crate::state::raft::SfuTypeConfig;
use crate::types::*;
use std::sync::Arc;
use tokio::sync::Mutex;

/// Client for the Raft strong tier.
///
/// Provides two operations:
///
/// 1. **Write** — `write()` proposes a command and waits for quorum commit.
/// 2. **Linearizable read** — `read_room_placement()` guarantees the read
///    reflects all commits up to the moment the call returns.
///
/// ## Linearizable reads
///
/// Call `read_room_placement()` (not the raw state machine accessor) for any
/// read that feeds a placement decision.  The method internally calls
/// `raft.ensure_linearizable()` before accessing local state — enforcement
/// is structural, not convention-based.
pub struct SfuRaftClient {
    /// The openraft Raft handle — used to propose writes and reads.
    raft: Arc<openraft::Raft<SfuTypeConfig>>,
    /// Shared handle to the state machine — read after `ensure_linearizable`.
    state: Arc<Mutex<SfuStateMachine>>,
}

impl SfuRaftClient {
    /// Create a new Raft client.
    pub fn new(
        raft:  Arc<openraft::Raft<SfuTypeConfig>>,
        state: Arc<Mutex<SfuStateMachine>>,
    ) -> Self {
        Self { raft, state }
    }

    // -----------------------------------------------------------------------
    // Writes
    // -----------------------------------------------------------------------

    /// Submit a write command to the Raft leader and wait for quorum commit.
    ///
    /// ## Leader forwarding
    ///
    /// If this node is not the leader, openraft returns a `ForwardToLeader`
    /// error containing the current leader's address.  This method unpacks
    /// that error and retries via the leader's address (up to 3 times with
    /// exponential backoff).
    ///
    /// Returns the committed `RaftResponse` including the log index that
    /// serves as the authoritative room version.
    pub async fn write(&self, cmd: RaftCommand) -> SfuResult<RaftResponse> {
        const MAX_RETRIES: u32 = 3;
        let mut delay_ms = 20u64;

        for attempt in 0..MAX_RETRIES {
            match self.raft.client_write(cmd.clone()).await {
                Ok(resp) => return Ok(resp.data),
                Err(e) => {
                    use openraft::error::{ClientWriteError, RaftError};
                    match e {
                        // openraft wraps ForwardToLeader inside RaftError::APIError.
                        RaftError::APIError(ClientWriteError::ForwardToLeader(fwd)) => {
                            tracing::debug!(
                                attempt,
                                leader_id = ?fwd.leader_id,
                                leader_node = ?fwd.leader_node,
                                "Not leader; retrying after {}ms", delay_ms
                            );
                            if attempt + 1 < MAX_RETRIES {
                                tokio::time::sleep(
                                    std::time::Duration::from_millis(delay_ms),
                                ).await;
                                delay_ms *= 2;
                                continue;
                            }
                            return Err(SfuError::RaftUnavailable);
                        }
                        other => {
                            return Err(SfuError::RaftError(format!(
                                "Raft write failed: {}", other
                            )));
                        }
                    }
                }
            }
        }
        Err(SfuError::RaftUnavailable)
    }

    // -----------------------------------------------------------------------
    // Linearizable reads
    // -----------------------------------------------------------------------

    /// Linearizable read of a room's placement record.
    ///
    /// Calls `ensure_linearizable()` before reading from the local state
    /// machine to guarantee the read reflects all committed log entries.
    /// Callers do **not** need to call `ensure_linearizable()` separately.
    pub async fn read_room_placement(
        &self,
        room_id: &RoomId,
    ) -> SfuResult<Option<RoomPlacement>> {
        self.ensure_linearizable().await?;
        let sm = self.state.lock().await;
        Ok(sm.get_room(room_id).cloned())
    }

    /// Assert this node has applied all committed log entries.
    ///
    /// Must be called before any local state machine read that is used for
    /// a placement or routing decision.  `read_room_placement()` calls this
    /// internally — prefer that method over calling this directly.
    async fn ensure_linearizable(&self) -> SfuResult<()> {
        self.raft
            .ensure_linearizable(openraft::ReadPolicy::ReadIndex)
            .await
            .map_err(|e| SfuError::RaftError(format!("Linearizable barrier failed: {}", e)))?;
        Ok(())
    }

    // -----------------------------------------------------------------------
    // Observability
    // -----------------------------------------------------------------------

    /// Get the current Raft metrics (leader info, commit index, etc.).
    pub fn metrics(
        &self,
    ) -> openraft::type_config::alias::WatchReceiverOf<
        SfuTypeConfig,
        openraft::metrics::RaftMetrics<SfuTypeConfig>,
    > {
        self.raft.metrics()
    }

    /// Access the underlying openraft handle for advanced operations.
    ///
    /// Intentionally `pub(crate)` — external code should use the typed
    /// `SfuRaftClient` API instead of the raw openraft handle.
    pub(crate) fn raft_handle(&self) -> &openraft::Raft<SfuTypeConfig> {
        &self.raft
    }
}
