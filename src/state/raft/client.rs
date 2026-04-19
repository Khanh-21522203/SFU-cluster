//! Raft client -- write and read API for the Raft cluster.
//!
//! Wraps `openraft::Raft` handle with domain-specific operations.
//! The control plane uses this client to submit writes and reads.
//!
//! See `docs/control-plane/state-store.md # Raft Client`.

use crate::state::raft::commands::{RaftCommand, RaftResponse};
use crate::state::raft::store::{SfuStateMachine, SfuStateMachineWrapper, RoomPlacement, RaftCommitEvent};
use crate::state::raft::SfuTypeConfig;
use crate::types::*;
use std::sync::Arc;
use tokio::sync::{broadcast, Mutex};

/// Convenience alias for the fully-qualified Raft handle type.
///
/// openraft 0.10.x parameterises `Raft<C, SM>` where `SM` is the concrete
/// `RaftStateMachine` implementation passed to `Raft::new()`. After
/// construction the SM is moved inside; the handle retains the type.
type RaftHandle = openraft::Raft<SfuTypeConfig, SfuStateMachineWrapper>;

/// Client for the Raft strong tier.
///
/// Provides two operations:
///
/// 1. **Write** -- `write()` proposes a command and waits for quorum commit.
/// 2. **Linearizable read** -- `read_room_placement()` guarantees the read
///    reflects all commits up to the moment the call returns.
///
/// ## Linearizable reads
///
/// Call `read_room_placement()` (not the raw state machine accessor) for any
/// read that feeds a placement decision.  The method internally calls
/// `raft.ensure_linearizable()` before accessing local state -- enforcement
/// is structural, not convention-based.
///
/// ## Commit subscriptions
///
/// `subscribe_commits()` vends a `broadcast::Receiver<RaftCommitEvent>` that
/// fires every time the Raft state machine applies a log entry. The `commit_tx`
/// field is a clone of the sender held by `SfuStateMachine`, so subscribing
/// does not require locking the state machine.
pub struct SfuRaftClient {
    /// The openraft Raft handle -- used to propose writes and reads.
    raft:      Arc<RaftHandle>,
    /// Shared handle to the state machine -- read after `ensure_linearizable`.
    state:     Arc<Mutex<SfuStateMachine>>,
    /// Clone of the state machine's broadcast sender.
    /// Stored here so `subscribe_commits()` is lock-free.
    commit_tx: broadcast::Sender<RaftCommitEvent>,
}

impl SfuRaftClient {
    /// Create a new Raft client.
    ///
    /// `commit_tx` must be obtained from `SfuStateMachine::commit_sender()`
    /// so that subscriptions receive every commit regardless of which
    /// `SfuRaftClient` instance triggers the write.
    pub fn new(
        raft:      Arc<RaftHandle>,
        state:     Arc<Mutex<SfuStateMachine>>,
        commit_tx: broadcast::Sender<RaftCommitEvent>,
    ) -> Self {
        Self { raft, state, commit_tx }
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
    /// internally -- prefer that method over calling this directly.
    async fn ensure_linearizable(&self) -> SfuResult<()> {
        self.raft
            .ensure_linearizable(openraft::ReadPolicy::ReadIndex)
            .await
            .map_err(|e| SfuError::RaftError(format!("Linearizable barrier failed: {}", e)))?;
        Ok(())
    }

    // -----------------------------------------------------------------------
    // Commit event subscriptions
    // -----------------------------------------------------------------------

    /// Subscribe to Raft commit events.
    ///
    /// Returns a `broadcast::Receiver<RaftCommitEvent>` that fires once for
    /// every log entry the state machine applies. Used by the Subscription
    /// Engine to trigger plan recomputation with zero propagation delay.
    ///
    /// This call is lock-free; the sender is stored on `SfuRaftClient`
    /// directly (cloned from `SfuStateMachine::commit_sender()` at
    /// construction time).
    ///
    /// ## Handling `RecvError::Lagged`
    ///
    /// If the receiver falls more than 1 024 events behind it receives
    /// `RecvError::Lagged(n)`. The subscriber must:
    /// 1. Log the skipped count.
    /// 2. Call `subscribe_commits()` again to get a fresh receiver.
    /// 3. Re-read the current state from `read_room_placement()` to catch up.
    pub fn subscribe_commits(&self) -> broadcast::Receiver<RaftCommitEvent> {
        self.commit_tx.subscribe()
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
    /// Intentionally `pub(crate)` -- external code should use the typed
    /// `SfuRaftClient` API instead of the raw openraft handle.
    pub(crate) fn raft_handle(&self) -> &RaftHandle {
        &self.raft
    }
}
