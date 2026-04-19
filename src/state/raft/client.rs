//! Raft client — write and read API for the Raft cluster.
//!
//! Wraps `openraft` client operations with timeout and retry logic.
//!
//! See `docs/control-plane/state-store.md § Raft Client`.

use crate::state::raft::commands::RaftCommand;
use crate::state::raft::store::RoomPlacement;
use crate::types::*;

/// Client for the Raft strong tier.
///
/// Handles leader discovery, request forwarding, and retries.
pub struct RaftClient {
    // TODO: openraft::Raft handle
    // TODO: Leader address cache
    // TODO: Retry configuration (max retries, backoff)
}

impl RaftClient {
    pub fn new() -> Self {
        Self {}
    }

    /// Submit a write command to the Raft leader.
    ///
    /// If this node is not the leader, forward to current leader.
    /// Retries up to 3 times with exponential backoff.
    pub async fn write(&self, cmd: RaftCommand) -> SfuResult<u64> {
        // TODO: Propose cmd to Raft
        // TODO: Wait for commit
        // TODO: Return log index (version)
        // TODO: Handle NotLeader → redirect → retry
        let _ = cmd;
        todo!("Implement Raft write")
    }

    /// Linearizable read of room placement.
    ///
    /// Ensures this node has applied all committed entries before reading.
    pub async fn read_room(&self, room_id: &RoomId) -> SfuResult<Option<RoomPlacement>> {
        // TODO: ReadIndex or ReadOnly approach
        // TODO: Wait for apply index to catch up
        // TODO: Read from local state machine
        let _ = room_id;
        todo!("Implement Raft read")
    }
}

impl Default for RaftClient {
    fn default() -> Self {
        Self::new()
    }
}
