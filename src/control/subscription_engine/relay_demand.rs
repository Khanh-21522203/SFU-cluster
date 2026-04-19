//! Relay demand matrix — determines which inter-node relay streams are needed.

// TODO: Implement compute_relay_demand():
//   - Input: current per-subscriber plans + room topology
//   - Output: RelayDemandMatrix { (pub_node, sub_node) → Set<SSRC> }
//   - An SSRC needs relay if publisher is on node A and any subscriber is on node B

// TODO: Implement compute_relay_diff():
//   - Input: old demand, new demand
//   - Output: RelayDiff { to_open: Vec<(NodeId, u32)>, to_close: Vec<(NodeId, u32)> }
