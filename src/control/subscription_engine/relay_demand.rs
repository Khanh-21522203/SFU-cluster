//! Relay demand matrix — determines which inter-node relay streams are needed.
//!
//! After computing subscription plans, the Subscription Engine builds a
//! `RelayDemandMatrix` describing which SSRCs must be relayed between which
//! node pairs. The diff between the old and new matrices drives
//! `open_relay_stream` and `close_relay_stream` calls.
//!
//! See `docs/control-plane/subscription-engine.md § Relay Stream Management`.

use crate::types::*;
use std::collections::{HashMap, HashSet};

// ---------------------------------------------------------------------------
// RelayDemandMatrix
// ---------------------------------------------------------------------------

/// Key for a relay demand entry: the pair of nodes that need a relay
/// connection (publisher_node → subscriber_node).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct RelayPair {
    pub publisher_node:  NodeId,
    pub subscriber_node: NodeId,
}

/// Maps each (publisher_node, subscriber_node) pair to the set of SSRCs that
/// must be relayed over that connection.
///
/// An SSRC is in the matrix iff:
/// - The publisher is on `publisher_node`, and
/// - At least one subscriber on `subscriber_node` is subscribed to that SSRC.
#[derive(Debug, Clone, Default)]
pub struct RelayDemandMatrix {
    pub entries: HashMap<RelayPair, HashSet<u32>>,
}

impl RelayDemandMatrix {
    pub fn new() -> Self {
        Self {
            entries: HashMap::new(),
        }
    }

    /// Record that an SSRC must be relayed from `publisher_node` to
    /// `subscriber_node`.
    pub fn add(&mut self, publisher_node: NodeId, subscriber_node: NodeId, ssrc: u32) {
        if publisher_node == subscriber_node {
            return; // Same node — no relay needed.
        }
        self.entries
            .entry(RelayPair { publisher_node, subscriber_node })
            .or_default()
            .insert(ssrc);
    }

    /// Returns all SSRCs that need to be relayed on a specific node pair.
    pub fn ssrcs_for(&self, pair: &RelayPair) -> Option<&HashSet<u32>> {
        self.entries.get(pair)
    }

    /// Returns `true` if this SSRC is already demanded on the given pair.
    pub fn contains(&self, pair: &RelayPair, ssrc: u32) -> bool {
        self.entries
            .get(pair)
            .map(|s| s.contains(&ssrc))
            .unwrap_or(false)
    }
}

// ---------------------------------------------------------------------------
// Demand computation
// ---------------------------------------------------------------------------

/// Build a `RelayDemandMatrix` from the full set of subscription plans for a
/// room and the room topology.
///
/// For each subscription entry in each plan:
/// 1. Find the publisher's node from the topology.
/// 2. Find the subscriber's node from the topology.
/// 3. If they differ, the SSRC must be relayed.
pub fn compute_relay_demand(
    plans:    &[SubscriptionPlan],
    topology: &RoomTopology,
) -> RelayDemandMatrix {
    let mut matrix = RelayDemandMatrix::new();

    // Build a lookup: peer_id → (node_id, Vec<TrackInfo>)
    let peer_info: HashMap<&PeerId, (&NodeId, &[TrackInfo])> = topology
        .participants
        .iter()
        .map(|(pid, ps)| (pid, (&ps.node, ps.publisher_tracks.as_slice())))
        .collect();

    for plan in plans {
        // Subscriber's node
        let subscriber_node = match peer_info.get(&plan.subscriber_id) {
            Some((node, _)) => (*node).clone(),
            None => continue,
        };

        for entry in &plan.entries {
            if !entry.active {
                continue;
            }

            // Publisher's node + SSRC
            if let Some((pub_node, tracks)) = peer_info.get(&entry.publisher_id) {
                let pub_node = (*pub_node).clone();

                // Find the SSRC for this TrackId.
                if let Some(ssrc) = tracks
                    .iter()
                    .find(|t| t.track_id == entry.track_id)
                    .map(|t| t.ssrc)
                {
                    matrix.add(pub_node, subscriber_node.clone(), ssrc);
                }
            }
        }
    }

    matrix
}

// ---------------------------------------------------------------------------
// Relay diff
// ---------------------------------------------------------------------------

/// Differences between two relay demand matrices.
///
/// - `to_open`: (publisher_node, subscriber_node, ssrc) triples that need a
///   new relay stream.
/// - `to_close`: (publisher_node, subscriber_node, ssrc) triples whose relay
///   streams are no longer needed.
#[derive(Debug, Clone, Default)]
pub struct RelayDiff {
    pub to_open:  Vec<(RelayPair, u32)>,
    pub to_close: Vec<(RelayPair, u32)>,
}

impl RelayDiff {
    pub fn is_empty(&self) -> bool {
        self.to_open.is_empty() && self.to_close.is_empty()
    }
}

/// Compute the diff between old and new relay demand matrices.
///
/// Returns the set of relay streams that must be opened (in `to_open`) and
/// the set that must be closed (in `to_close`).
pub fn compute_relay_diff(old: &RelayDemandMatrix, new: &RelayDemandMatrix) -> RelayDiff {
    let mut diff = RelayDiff::default();

    // SSRCs/pairs in new but not in old → open.
    for (pair, ssrcs) in &new.entries {
        for &ssrc in ssrcs {
            if !old.contains(pair, ssrc) {
                diff.to_open.push((pair.clone(), ssrc));
            }
        }
    }

    // SSRCs/pairs in old but not in new → close.
    for (pair, ssrcs) in &old.entries {
        for &ssrc in ssrcs {
            if !new.contains(pair, ssrc) {
                diff.to_close.push((pair.clone(), ssrc));
            }
        }
    }

    diff
}
