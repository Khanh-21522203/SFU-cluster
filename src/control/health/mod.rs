//! Node Health Monitor — heartbeat tracking and failure declaration.
//!
//! See `docs/architecture.md § Node Health State Machine`.

pub mod monitor;
pub mod failure;
pub mod rebalancing;
