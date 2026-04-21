//! WebRTC Transport — ICE/STUN binding + DTLS handshake for each peer connection.
//!
//! # Architecture
//!
//! Each WebRTC peer session has one `PeerTransport`.  The transport manages:
//!
//! 1. **ICE** — Responds to STUN Binding Requests from the client.  On first
//!    successful binding, resolves the peer's `SocketAddr`.
//! 2. **DTLS** — Performs the DTLS 1.2 handshake using the cluster certificate.
//!    On completion, extracts SRTP key material and emits a `TransportEvent`.
//! 3. **Events** — Emits `TransportEvent`s consumed by the forwarding engine
//!    and the Subscription Engine to wire the live media path.
//!
//! # Data Flow
//!
//! ```text
//! UDP recv → pipeline.classify_packet()
//!   ├─ STUN  → transport_mgr.handle_stun(transport_key, data, src_addr)
//!   └─ DTLS  → transport_mgr.handle_dtls(transport_key, data)
//!
//! transport_mgr emits:
//!   PeerAddrResolved   → update EgressEntry.peer_addr in SubscriptionTable
//!   DtlsEstablished    → srtp_pool.register_session(key, material)
//!   TransportFailed    → clean up session
//! ```
//!
//! # Isolation
//!
//! This module MUST NOT import `crate::control` or `crate::policy`.
//! It is a data-plane component: it emits events, not commands.
//!
//! See `docs/data-plane/forwarding.md § Transport`.

pub mod conn;
pub mod peer;
pub mod stun;

pub use peer::{PeerTransportConfig, PeerTransportManager, TransportEvent};
