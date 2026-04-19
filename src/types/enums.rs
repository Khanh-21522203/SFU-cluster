//! Enumerations for participant state, node health, media kind,
//! placement strategy, and other categorical domain values.

use serde::{Serialize, Deserialize};

/// Participant lifecycle state within a room.
///
/// State Machine: Connecting → Active → Migrating → Active (or Leaving)
/// See `docs/control-plane/room-manager.md § Participant State Machine`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum PeerState {
    /// ICE/DTLS in progress on the assigned SFU node. No media yet.
    Connecting,
    /// Full media session. Publisher tracks registered. Subscriptions active.
    Active,
    /// ICE restart in progress. Old node still forwarding; new node being prepared.
    Migrating,
    /// Graceful or abrupt exit. Subscriptions being torn down.
    Leaving,
}

/// Node health as determined by SWIM gossip + Node Health Monitor.
///
/// State Machine: Alive → Suspect (3 missed heartbeats) → Dead (2 more)
/// See `docs/architecture.md § Node Health State Machine`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum NodeHealth {
    Alive,
    Suspect,
    Dead,
}

/// Media kind for a published track.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum MediaKind {
    Audio,
    Video,
}

/// Room placement strategy (configured at room creation).
///
/// See `docs/control-plane/room-manager.md § Placement Strategies`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum PlacementStrategy {
    /// Force all participants onto the same node. Zero relay.
    CoLocation,
    /// Place by geo-proximity to minimize publisher→SFU latency.
    GeoAware,
    /// Full control delegated to the Policy Executor's PlacementPolicy.
    Policy,
}

/// Reason a specific node was chosen for placement (audit trail).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum PlacementReason {
    CoLocation,
    GeoProximity,
    LoadBalance,
    PolicyCustom,
}

/// Trigger that caused a rebalancing evaluation.
///
/// See `docs/policy/framework.md § RebalancingPolicy`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum RebalancingTrigger {
    CpuThreshold,
    BandwidthSaturated,
    PeriodicEval,
    Manual,
}

/// Reason a node was declared failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum FailureReason {
    HeartbeatTimeout,
    NetworkPartition,
    ManualDrain,
}
