//! Cascade relay graph construction.
//!
//! When a room spans multiple SFU nodes, the Room Manager builds a
//! cascade relay graph defining which nodes relay to which other nodes.
//! The CascadeRoutingPolicy determines the relay paths.
//!
//! Invariant: relay depth ≤ 2 hops (platform-enforced).
//!
//! See `docs/control-plane/room-manager.md § Cascade Graph`.

// TODO: Implement cascade graph builder:
//   - For each publisher_node × subscriber_node pair:
//     - Call CascadeRoutingPolicy to get relay path
//     - Validate: path.hops.len() <= 3
//     - Add edges to graph
//   - Return Graph { edges: Vec<(NodeId, NodeId)> }

// TODO: Implement cascade graph optimizer:
//   - Deduplicate relay streams (multiple subscribers on same node)
//   - Identify full mesh vs. star topology based on room size
