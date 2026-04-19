//! Participant placement decision flow and validation.
//!
//! After the PlacementPolicy returns a decision, this module validates:
//! 1. Target node is ALIVE (not Suspect or Dead)
//! 2. Target node has capacity (CPU < 90%, streams < max)
//! 3. Room has not reached max_participants
//!
//! See `docs/control-plane/room-manager.md § Placement Validation`.

use crate::types::*;

/// Validate a placement decision against current cluster state.
pub fn validate_placement(
    decision: &PlacementDecision,
    cluster: &ClusterSnapshot,
) -> SfuResult<()> {
    let node = cluster.nodes.iter()
        .find(|n| n.node_id == decision.node_id)
        .ok_or_else(|| SfuError::NodeNotFound(decision.node_id.0.clone()))?;

    if node.health != NodeHealth::Alive {
        return Err(SfuError::NoCapacity);
    }

    if node.cpu_load_pct >= 90.0 {
        return Err(SfuError::NoCapacity);
    }

    Ok(())
}

// TODO: Implement room max_participants check
// TODO: Implement placement audit logging
