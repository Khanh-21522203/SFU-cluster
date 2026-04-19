//! Push SubscriptionTable snapshots to SFU nodes via gRPC.

// TODO: Implement push_tables():
//   - Input: HashMap<NodeId, SubscriptionTable>, SFU node gRPC client pool
//   - For each (node, table): call SfuNodeControl.set_subscription_table()
//   - Timeout: 500 ms per node
//   - On timeout: retry once, then log error + alert
//   - Emit metrics: sfu_subscription_push_ms histogram
