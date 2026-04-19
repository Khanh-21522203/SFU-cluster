//! Core domain structs used across all modules.
//!
//! These are the canonical in-memory representations. Proto ↔ domain
//! conversions will live in the `proto` module.

use crate::types::ids::*;
use crate::types::enums::*;
use serde::{Serialize, Deserialize};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::time::Instant;

// ---------------------------------------------------------------------------
// Room & Participant
// ---------------------------------------------------------------------------

/// Full room topology — the Room Manager's view of a room.
///
/// Stored in the Raft strong tier (authoritative) and propagated
/// to the gossip hot tier for fast reads.
#[derive(Debug, Clone)]
pub struct RoomTopology {
    pub room_id:      RoomId,
    pub participants: HashMap<PeerId, ParticipantState>,
    pub node_groups:  HashMap<NodeId, Vec<PeerId>>,
    pub relay_graph:  Vec<(NodeId, NodeId)>,
    /// Monotonically increasing per room. Assigned by Raft.
    pub version:      u64,
}

/// Per-participant state within a room.
#[derive(Debug, Clone)]
pub struct ParticipantState {
    pub peer_id:          PeerId,
    pub node:             NodeId,
    pub publisher_tracks: Vec<TrackInfo>,
    pub subscriptions:    Vec<TrackId>,
    pub joined_at:        Instant,
    pub state:            PeerState,
}

/// Room configuration set at creation time via `CreateRoom`.
///
/// See `docs/control-plane/room-manager.md § CreateRoom`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RoomConfig {
    pub placement_strategy:    PlacementStrategy,
    pub co_location_threshold: u32,
    pub max_participants:      u32,
    pub jitter_buffer_ms:      u32,
    pub policy_hints:          HashMap<String, String>,
}

impl Default for RoomConfig {
    fn default() -> Self {
        Self {
            placement_strategy:    PlacementStrategy::CoLocation,
            co_location_threshold: 8,
            max_participants:      0, // 0 = unlimited
            jitter_buffer_ms:      0, // 0 = disabled
            policy_hints:          HashMap::new(),
        }
    }
}

// ---------------------------------------------------------------------------
// Track & Simulcast
// ---------------------------------------------------------------------------

/// Information about a published media track.
#[derive(Debug, Clone)]
pub struct TrackInfo {
    pub track_id:         TrackId,
    pub kind:             MediaKind,
    pub ssrc:             u32,
    pub bitrate_kbps:     u32,
    pub available_layers: Vec<SimulcastLayer>,
}

/// Simulcast layer descriptor (available on a published track).
#[derive(Debug, Clone, Copy)]
pub struct SimulcastLayer {
    /// 0=low, 1=medium, 2=high
    pub spatial:      u8,
    /// 0=lowest, 1=mid, 2=highest
    pub temporal:     u8,
    pub bitrate_kbps: u32,
}

/// Simulcast layer configuration (target for a subscriber).
///
/// Used in `EgressEntry.simulcast_config` and policy layer hints.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LayerConfig {
    pub spatial:  u8,
    pub temporal: u8,
}

// ---------------------------------------------------------------------------
// Node & Cluster
// ---------------------------------------------------------------------------

/// Node capacity snapshot — published to gossip hot tier every 1 s.
///
/// See `docs/control-plane/state-store.md § node/capacity/{node_id}`.
#[derive(Debug, Clone)]
pub struct NodeCapacity {
    pub node_id:               NodeId,
    pub region:                String,
    pub data_center:           String,
    pub cpu_load_pct:          f32,
    pub active_streams:        u32,
    pub egress_bandwidth_gbps: f32,
    pub active_rooms:          u32,
    pub active_peers:          u32,
    pub health:                NodeHealth,
    pub reported_at_unix_ms:   i64,
}

/// Cluster-wide snapshot assembled from the gossip hot tier.
/// Passed to policy calls as immutable context.
#[derive(Debug, Clone)]
pub struct ClusterSnapshot {
    pub nodes: Vec<NodeCapacity>,
}

// ---------------------------------------------------------------------------
// Policy I/O
// ---------------------------------------------------------------------------

/// Immutable context passed to every policy call.
///
/// See `docs/policy/framework.md § PolicyContext`.
#[derive(Debug, Clone)]
pub struct PolicyContext {
    pub cluster:          ClusterSnapshot,
    pub room:             RoomState,
    pub config:           HashMap<String, String>,
    pub timestamp_unix_ms: i64,
}

/// Room state as seen by the policy — a read-only snapshot.
#[derive(Debug, Clone)]
pub struct RoomState {
    pub room_id:      RoomId,
    pub config:       RoomConfig,
    pub participants: Vec<ParticipantInfo>,
    pub relay_edges:  Vec<(NodeId, NodeId)>,
    pub version:      u64,
}

/// Participant info included in policy context.
#[derive(Debug, Clone)]
pub struct ParticipantInfo {
    pub peer_id:          PeerId,
    pub node_id:          NodeId,
    pub publisher_tracks: Vec<TrackInfo>,
    pub state:            PeerState,
    pub region:           String,
    pub joined_at_unix_ms: i64,
    pub is_idle:          bool,
}

/// Information about a joining peer (input to PlacementPolicy).
#[derive(Debug, Clone)]
pub struct PeerInfo {
    pub peer_id:    PeerId,
    pub region:     String,
    pub publishing: MediaKind,
}

/// Placement decision returned by PlacementPolicy.
#[derive(Debug, Clone)]
pub struct PlacementDecision {
    pub node_id: NodeId,
    pub reason:  String,
    pub code:    PlacementReason,
}

/// Subscription plan for a single subscriber.
#[derive(Debug, Clone)]
pub struct SubscriptionPlan {
    pub subscriber_id: PeerId,
    pub version:       u64,
    pub entries:       Vec<SubscriptionEntry>,
}

/// One entry in a subscription plan.
#[derive(Debug, Clone)]
pub struct SubscriptionEntry {
    pub track_id:     TrackId,
    pub publisher_id: PeerId,
    pub active:       bool,
    pub max_layer:    LayerConfig,
    pub priority:     u8,
}

/// Rebalancing decision returned by RebalancingPolicy.
#[derive(Debug, Clone)]
pub struct RebalancingDecision {
    pub should_rebalance: bool,
    pub migrations:       Vec<MigrationRequest>,
    pub reason:           String,
}

/// Single migration request within a rebalancing decision.
#[derive(Debug, Clone)]
pub struct MigrationRequest {
    pub peer_id:   PeerId,
    pub from_node: NodeId,
    pub to_node:   NodeId,
    pub reason:    String,
}

/// Relay path returned by CascadeRoutingPolicy.
#[derive(Debug, Clone)]
pub struct RelayPath {
    /// hops[0] = publisher_node, hops[last] = subscriber_node.
    /// Platform enforces: len(hops) <= 3 (max 2 intermediate hops).
    pub hops:   Vec<NodeId>,
    pub reason: String,
}

/// Peer stats for eviction ranking input.
#[derive(Debug, Clone)]
pub struct PeerStats {
    pub peer_id:             PeerId,
    pub is_idle:             bool,
    pub is_audio_only:       bool,
    pub publish_bitrate_kbps: u32,
    pub joined_at_unix_ms:   i64,
    pub subscriber_count:    u32,
}

/// Node registration record (Raft strong tier).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeRegistration {
    pub node_id:        NodeId,
    pub advertise_addr: SocketAddr,
    pub region:         String,
    pub data_center:    String,
}
