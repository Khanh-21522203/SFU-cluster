//! Subscription plan aggregation — builds per-node SubscriptionTables.

// TODO: Implement aggregate_to_tables():
//   - Input: Vec<SubscriptionPlan> (per subscriber) + RoomTopology
//   - Group entries by target node (subscriber's node)
//   - For each node: build SubscriptionTable { SSRC → Vec<EgressEntry> }
//   - Assign version = room_topology_version × 10000 + subscriber_seq
