//! Rebalancing evaluator — triggered when CPU/BW thresholds are exceeded.
//!
//! Flow:
//! 1. NHM detects node CPU > 85% consistently (30 s window)
//! 2. Call RebalancingPolicy for migration plan
//! 3. If policy says rebalance: trigger Migration Coordinator
//! 4. Rate limit: max 10% concurrent migrations per node
//!
//! See `docs/policy/framework.md § RebalancingPolicy`.

// TODO: Implement RebalancingEvaluator struct
// TODO: Implement CPU threshold window tracking
// TODO: Implement integration with Migration Coordinator
// TODO: Implement wave-based migration (5 s intervals between waves)
