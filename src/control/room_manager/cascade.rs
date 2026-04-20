//! Cascade relay graph construction.
//!
//! When a room spans multiple SFU nodes, the Room Manager builds a
//! cascade relay graph defining which nodes relay to which other nodes.
//! The `CascadeRoutingPolicy` determines the relay path for each
//! (publisher_node, subscriber_node) pair.
//!
//! Platform invariant: relay depth ≤ 2 hops (publisher → optional relay
//! node → subscriber). This is enforced here — paths with > 3 hops are
//! rejected.
//!
//! See `docs/control-plane/room-manager.md § Cascade Relay Graph Construction`.

use crate::policy::client::PolicyClient;
use crate::types::*;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

// ---------------------------------------------------------------------------
// Relay graph types
// ---------------------------------------------------------------------------

/// A directed relay edge: packets produced by `source` are forwarded to
/// `destination` over a QUIC connection.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct RelayEdge {
    pub source:      NodeId,
    pub destination: NodeId,
}

/// Full relay graph for a room — a set of directed edges between nodes.
#[derive(Debug, Clone, Default)]
pub struct RelayGraph {
    pub edges: HashSet<RelayEdge>,
}

impl RelayGraph {
    pub fn new() -> Self {
        Self {
            edges: HashSet::new(),
        }
    }

    pub fn add_edge(&mut self, source: NodeId, destination: NodeId) {
        if source != destination {
            self.edges.insert(RelayEdge { source, destination });
        }
    }

    /// Returns `true` if any edge crosses the given pair.
    pub fn has_edge(&self, source: &NodeId, destination: &NodeId) -> bool {
        self.edges.contains(&RelayEdge {
            source:      source.clone(),
            destination: destination.clone(),
        })
    }

    /// All unique source nodes that relay to `destination`.
    pub fn sources_for(&self, destination: &NodeId) -> Vec<&NodeId> {
        self.edges
            .iter()
            .filter(|e| &e.destination == destination)
            .map(|e| &e.source)
            .collect()
    }

    /// Flat list of (source, destination) pairs — useful for serialisation.
    pub fn as_pairs(&self) -> Vec<(NodeId, NodeId)> {
        self.edges
            .iter()
            .map(|e| (e.source.clone(), e.destination.clone()))
            .collect()
    }
}

// ---------------------------------------------------------------------------
// CascadeGraphBuilder
// ---------------------------------------------------------------------------

/// Builds the relay graph for a room after a topology change.
///
/// Calls `CascadeRoutingPolicy` for each unique (publisher_node,
/// subscriber_node) pair where they differ, collects the relay paths, and
/// merges them into a [`RelayGraph`].
pub struct CascadeGraphBuilder {
    policy_client: Arc<PolicyClient>,
}

impl CascadeGraphBuilder {
    pub fn new(policy_client: Arc<PolicyClient>) -> Self {
        Self { policy_client }
    }

    /// Build the relay graph for a room given its current topology.
    ///
    /// This is called after every placement write. The graph is rebuilt from
    /// scratch (not incrementally) because the diff is cheap compared to the
    /// gRPC policy calls that would be needed for incremental updates.
    pub async fn build(
        &self,
        topology: &RoomTopology,
        context: &PolicyContext,
    ) -> SfuResult<RelayGraph> {
        // Collect all (publisher_node, subscriber_node) pairs where the nodes
        // differ. Deduplicate so we call the policy once per unique pair.
        let node_pairs = extract_cross_node_pairs(topology);

        let mut graph = RelayGraph::new();

        for (publisher_node, subscriber_node) in node_pairs {
            let path = self
                .policy_client
                .select_relay_path(context, &publisher_node, &subscriber_node)
                .await?;

            // Enforce platform invariant: max 3 hops in a path
            // (publisher → ... → subscriber), which means at most 2
            // intermediate relay nodes (hops.len() ≤ 3).
            if path.hops.len() > 3 {
                return Err(SfuError::Internal(format!(
                    "CascadeRoutingPolicy returned path with {} hops (max 3) \
                     for pair ({publisher_node} → {subscriber_node})",
                    path.hops.len()
                )));
            }

            // Add one directed edge per consecutive hop pair.
            for window in path.hops.windows(2) {
                graph.add_edge(window[0].clone(), window[1].clone());
            }
        }

        Ok(graph)
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Extract all unique (publisher_node, subscriber_node) pairs from a topology
/// where the publisher and subscriber are on different nodes.
///
/// In a multi-node room every participant publishes tracks, and every other
/// participants is a potential subscriber. The pairs where nodes differ form
/// the set of relay requirements.
fn extract_cross_node_pairs(topology: &RoomTopology) -> Vec<(NodeId, NodeId)> {
    let nodes: Vec<&NodeId> = topology.node_groups.keys().collect();
    let mut pairs = Vec::new();
    let mut seen = HashSet::new();

    for &src in &nodes {
        for &dst in &nodes {
            if src == dst {
                continue;
            }
            let key = if src < dst { (src, dst) } else { (dst, src) };
            if seen.insert(key) {
                pairs.push((src.clone(), dst.clone()));
            }
        }
    }

    pairs
}

/// Diff two relay graphs and return the edges to open and close.
#[derive(Debug, Clone, Default)]
pub struct RelayGraphDiff {
    pub to_open:  Vec<RelayEdge>,
    pub to_close: Vec<RelayEdge>,
}

pub fn diff_relay_graphs(old: &RelayGraph, new: &RelayGraph) -> RelayGraphDiff {
    let to_open = new
        .edges
        .iter()
        .filter(|e| !old.edges.contains(*e))
        .cloned()
        .collect();

    let to_close = old
        .edges
        .iter()
        .filter(|e| !new.edges.contains(*e))
        .cloned()
        .collect();

    RelayGraphDiff { to_open, to_close }
}

// ---------------------------------------------------------------------------
// Node group summarisation
// ---------------------------------------------------------------------------

/// Group participants by the node they are currently assigned to.
///
/// Returns `HashMap<NodeId, Vec<PeerId>>`.
pub fn group_by_node(topology: &RoomTopology) -> HashMap<NodeId, Vec<PeerId>> {
    let mut groups: HashMap<NodeId, Vec<PeerId>> = HashMap::new();
    for (peer_id, state) in &topology.participants {
        groups.entry(state.node.clone()).or_default().push(peer_id.clone());
    }
    groups
}
