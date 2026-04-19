//! Policy Framework — customization surface for cluster behavior.
//!
//! All cluster customization is confined to six policy traits. The control
//! plane calls policies via the `PolicyClient`, which wraps gRPC calls to
//! the Policy Executor process with timeout + fallback.
//!
//! # Import Rule (ENFORCED BY CODE REVIEW)
//!
//! This module MUST NOT import `crate::control` or `crate::state`.
//! Policy traits receive immutable `PolicyContext` — no side effects.
//!
//! See `docs/policy/framework.md` for full specification.

pub mod traits;
pub mod defaults;
pub mod client;
pub mod context;

pub use traits::*;
pub use client::PolicyClient;
