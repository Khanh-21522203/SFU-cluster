//! Plan diff algorithm — computes minimal changes between plan versions.

// TODO: Implement compute_diff():
//   - Input: old SubscriptionPlan, new SubscriptionPlan
//   - Output: PlanDiff { added: Vec<SubscriptionEntry>, removed: Vec<TrackId>,
//                        modified: Vec<(TrackId, LayerConfig)> }
//   - Used to minimize the number of egress entries changed in a table swap
