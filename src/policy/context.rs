//! PolicyContext builder — constructs immutable context for policy calls.
//!
//! The context is assembled from current cluster state and room state.
//! It is passed to all policy calls as a read-only snapshot.
//!
//! See `docs/policy/framework.md § PolicyContext`.

use crate::types::*;
use std::collections::HashMap;

/// Build a `PolicyContext` from current state.
pub struct PolicyContextBuilder {
    cluster:   Option<ClusterSnapshot>,
    room:      Option<RoomState>,
    config:    HashMap<String, String>,
}

impl PolicyContextBuilder {
    pub fn new() -> Self {
        Self {
            cluster: None,
            room:    None,
            config:  HashMap::new(),
        }
    }

    pub fn cluster(mut self, snapshot: ClusterSnapshot) -> Self {
        self.cluster = Some(snapshot);
        self
    }

    pub fn room(mut self, state: RoomState) -> Self {
        self.room = Some(state);
        self
    }

    pub fn config(mut self, hints: HashMap<String, String>) -> Self {
        self.config = hints;
        self
    }

    pub fn build(self) -> SfuResult<PolicyContext> {
        Ok(PolicyContext {
            cluster: self.cluster.ok_or_else(|| {
                SfuError::Internal("PolicyContext requires cluster snapshot".into())
            })?,
            room: self.room.ok_or_else(|| {
                SfuError::Internal("PolicyContext requires room state".into())
            })?,
            config: self.config,
            timestamp_unix_ms: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as i64,
        })
    }
}

impl Default for PolicyContextBuilder {
    fn default() -> Self {
        Self::new()
    }
}
