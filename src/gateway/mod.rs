//! Signal Gateway — WebSocket and gRPC signaling server.
//!
//! Entry point for all client interactions. Handles authentication,
//! rate limiting, and routes signaling messages to the Room Manager.
//!
//! See `docs/components.md § Signal Gateway`.

pub mod websocket;
pub mod grpc;
pub mod auth;
pub mod rate_limiter;
pub mod session;
