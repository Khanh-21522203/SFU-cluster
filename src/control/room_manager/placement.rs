//! Participant placement decision flow and validation.
//!
//! After the PlacementPolicy returns a decision, this module validates:
//! 1. Target node is ALIVE (not Suspect or Dead)
//! 2. Target node has CPU headroom  (cpu_load_pct < 90%)
//! 3. Target node has stream headroom
//! 4. Room has not reached max_participants
//!
//! See `docs/control-plane/room-manager.md § Placement Validation`.

use crate::types::*;
use std::time::{SystemTime, UNIX_EPOCH};

// ---------------------------------------------------------------------------
// Placement validation
// ---------------------------------------------------------------------------

/// Validate a placement decision against current cluster state.
///
/// Returns `Ok(())` if the target node can accept the participant, or an
/// appropriate `SfuError` variant if the node fails any capacity check.
///
/// Checks (in order):
/// 1. Node exists in the cluster snapshot.
/// 2. Node health is `Alive`.
/// 3. Node CPU load is below 90%.
/// 4. Node stream count is below the soft limit.
pub fn validate_placement(
    decision: &PlacementDecision,
    cluster: &ClusterSnapshot,
) -> SfuResult<()> {
    let node = cluster
        .nodes
        .iter()
        .find(|n| n.node_id == decision.node_id)
        .ok_or_else(|| SfuError::NodeNotFound(decision.node_id.0.clone()))?;

    if node.health != NodeHealth::Alive {
        return Err(SfuError::NoCapacity);
    }

    // CPU headroom: reject if >= 90% to absorb gossip staleness (see docs §
    // Capacity Check note on v1 staleness).
    if node.cpu_load_pct >= 90.0 {
        return Err(SfuError::NoCapacity);
    }

    // Stream headroom: soft-limit at 90% of a conservative max.
    // TODO: make max_srtp_sessions configurable from NodeConfig.
    const MAX_SRTP_SESSIONS: u32 = 1_000;
    if node.active_streams >= (MAX_SRTP_SESSIONS as f32 * 0.9) as u32 {
        return Err(SfuError::NoCapacity);
    }

    Ok(())
}

/// Validate that a room has not exceeded its configured `max_participants`.
///
/// `current_count` should be the number of participants **already** in the room
/// (before the new one is added).
pub fn validate_room_capacity(config: &RoomConfig, current_count: usize) -> SfuResult<()> {
    if config.max_participants == 0 {
        // 0 = unlimited
        return Ok(());
    }
    if current_count >= config.max_participants as usize {
        return Err(SfuError::NoCapacity);
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Co-location fallback
// ---------------------------------------------------------------------------

/// Select the fallback node (lowest CPU among ALIVE nodes) when the chosen
/// placement decision fails validation or the policy times out.
pub fn select_fallback_node(cluster: &ClusterSnapshot) -> SfuResult<PlacementDecision> {
    let best = cluster
        .nodes
        .iter()
        .filter(|n| n.health == NodeHealth::Alive && n.cpu_load_pct < 90.0)
        .min_by(|a, b| a.cpu_load_pct.partial_cmp(&b.cpu_load_pct).unwrap_or(std::cmp::Ordering::Equal));

    match best {
        Some(node) => Ok(PlacementDecision {
            node_id: node.node_id.clone(),
            reason: format!("fallback: lowest CPU ({:.1}%)", node.cpu_load_pct),
            code: PlacementReason::LoadBalance,
        }),
        None => Err(SfuError::NoCapacity),
    }
}

// ---------------------------------------------------------------------------
// PolicyContext builder for placement calls
// ---------------------------------------------------------------------------

/// Build an immutable `PolicyContext` snapshot for a placement call.
///
/// Assembles the cluster snapshot + room state needed by `PlacementPolicy`.
pub fn build_placement_context(
    cluster: ClusterSnapshot,
    room_id: &RoomId,
    config: RoomConfig,
    participants: Vec<ParticipantInfo>,
) -> PolicyContext {
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64;

    PolicyContext {
        cluster,
        room: RoomState {
            room_id: room_id.clone(),
            config: config.clone(),
            participants,
            relay_edges: Vec::new(),
            version: 0,
        },
        config: config.policy_hints.clone(),
        timestamp_unix_ms: now_ms,
    }
}
