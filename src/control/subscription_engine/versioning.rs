//! Subscription plan versioning — ensures ordered, idempotent plan application.
//!
//! ## Version scheme
//!
//! ```text
//! plan_version = room_topology_version × 10_000 + subscriber_sequence
//! ```
//!
//! This guarantees that any plan computed from a *newer* topology always has
//! a higher version number than any plan from an *older* topology, regardless
//! of which control-plane instance computed it or in what order the pushes
//! arrive at the SFU node.
//!
//! SFU nodes apply a new `SubscriptionTable` only when its version is
//! **strictly greater** than the currently active version. Lower-version
//! pushes return `was_stale = true` and are ignored.
//!
//! ## VersionTracker
//!
//! The [`VersionTracker`] keeps:
//! - A per-room monotonic topology version counter.
//! - A per-(room, subscriber) sequence number to handle concurrent recomputes
//!   within the same topology version.
//! - A per-node last-pushed version cache to detect stale pushes.

use crate::types::{NodeId, PeerId, RoomId};
use std::collections::HashMap;
use std::sync::Mutex;

// ---------------------------------------------------------------------------
// Version formula
// ---------------------------------------------------------------------------

/// Combine a Raft topology version and a per-subscriber sequence number into
/// a monotonically increasing plan version.
///
/// The multiplier (10_000) allows up to 10 000 plan recomputes within a
/// single topology version before overflowing into the next topology's range.
/// In practice only 1–2 recomputes occur per topology change.
pub fn make_plan_version(topology_version: u64, subscriber_seq: u32) -> u64 {
    topology_version
        .saturating_mul(10_000)
        .saturating_add(subscriber_seq as u64)
}

// ---------------------------------------------------------------------------
// VersionTracker
// ---------------------------------------------------------------------------

/// Tracks plan versions per room and subscriber.
///
/// Thread-safe; held as `Arc<VersionTracker>` by the Subscription Engine.
pub struct VersionTracker {
    inner: Mutex<VersionTrackerInner>,
}

struct VersionTrackerInner {
    /// Per-(room, subscriber) sequence counters.
    /// Reset when the topology_version for a room increments.
    sequences: HashMap<(RoomId, PeerId), (u64, u32)>, // (topo_ver, seq)

    /// Per-node last-pushed plan version.
    /// Used to detect if a push response says `was_stale = true`.
    last_pushed: HashMap<(NodeId, PeerId), u64>,
}

impl VersionTracker {
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(VersionTrackerInner {
                sequences:   HashMap::new(),
                last_pushed: HashMap::new(),
            }),
        }
    }

    /// Allocate the next plan version for `(room_id, subscriber_id)` at
    /// `topology_version`.
    ///
    /// If `topology_version` changed since the last call for this subscriber,
    /// the sequence resets to 0.
    pub fn next_version(
        &self,
        room_id: &RoomId,
        subscriber_id: &PeerId,
        topology_version: u64,
    ) -> u64 {
        let mut inner = self.inner.lock().expect("version tracker lock poisoned");
        let key = (room_id.clone(), subscriber_id.clone());

        let seq = match inner.sequences.get_mut(&key) {
            Some((topo, seq)) if *topo == topology_version => {
                *seq += 1;
                *seq
            }
            _ => {
                // New topology version — reset sequence.
                inner.sequences.insert(key, (topology_version, 0));
                0
            }
        };

        make_plan_version(topology_version, seq)
    }

    /// Record that a plan was pushed to a node at `version`.
    pub fn record_push(&self, node_id: &NodeId, subscriber_id: &PeerId, version: u64) {
        let mut inner = self.inner.lock().expect("version tracker lock poisoned");
        inner
            .last_pushed
            .insert((node_id.clone(), subscriber_id.clone()), version);
    }

    /// Get the last-pushed version for a (node, subscriber) pair.
    ///
    /// Returns `0` if no plan has been pushed yet (initial state).
    pub fn last_pushed_version(&self, node_id: &NodeId, subscriber_id: &PeerId) -> u64 {
        let inner = self.inner.lock().expect("version tracker lock poisoned");
        inner
            .last_pushed
            .get(&(node_id.clone(), subscriber_id.clone()))
            .copied()
            .unwrap_or(0)
    }

    /// Remove all version state for a room (called on `DestroyRoom`).
    pub fn remove_room(&self, room_id: &RoomId) {
        let mut inner = self.inner.lock().expect("version tracker lock poisoned");
        inner.sequences.retain(|(r, _), _| r != room_id);
    }

    /// Remove all version state for a subscriber across all nodes.
    pub fn remove_subscriber(&self, room_id: &RoomId, subscriber_id: &PeerId) {
        let mut inner = self.inner.lock().expect("version tracker lock poisoned");
        let key = (room_id.clone(), subscriber_id.clone());
        inner.sequences.remove(&key);
        inner
            .last_pushed
            .retain(|(_, s), _| s != subscriber_id);
    }
}

impl Default for VersionTracker {
    fn default() -> Self {
        Self::new()
    }
}
