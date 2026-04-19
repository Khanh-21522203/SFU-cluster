//! Control Plane — Room Manager, Subscription Engine, Health Monitor.
//!
//! The control plane operates on millisecond timescales and orchestrates:
//! - Room lifecycle and participant placement
//! - Subscription plan computation and push
//! - Node health monitoring and failure recovery
//! - Background maintenance workers
//!
//! See `docs/control-plane/` for full specifications.

pub mod room_manager;
pub mod subscription_engine;
pub mod health;
pub mod workers;
