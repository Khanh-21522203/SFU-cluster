//! RTP Forwarding Engine — Data Plane Hot Path
//!
//! This module owns the microsecond-latency media forwarding pipeline.
//!
//! # Import Rule (ENFORCED BY CODE REVIEW)
//!
//! This module MUST NOT import `crate::control`, `crate::state`, or
//! `crate::policy`. The only interface with the control plane is the
//! `SubscriptionTableHandle` — an atomic pointer swapped externally.
//!
//! See `docs/data-plane/forwarding.md` for full specification.

pub mod subscription_table;
pub mod router;
pub mod simulcast_gate;
pub mod srtp;
pub mod ssrc_rewriter;
pub mod nack_buffer;
pub mod jitter_buffer;
pub mod rtcp;
pub mod pipeline;
pub mod rtp_ext;
pub mod bwe;

pub use subscription_table::{SubscriptionTable, SubscriptionTableHandle, EgressEntry};
pub use router::{RtpRouter, RtpPacket, RouteResult};
pub use pipeline::PacketKind;
