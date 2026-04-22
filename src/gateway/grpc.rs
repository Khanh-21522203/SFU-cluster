//! gRPC signaling server — server-to-server bidirectional signaling (P2).
//!
//! Implements `SignalingService` (defined in `proto/signaling.proto`, P2).
//! This module is a documented stub. The WebSocket path (`websocket.rs`) is
//! the primary signaling transport for v1.
//!
//! # Intended use
//!
//! Server-to-server signaling is used when two backend services need to
//! establish WebRTC sessions without a human client. Examples:
//! - SFU-to-SFU cascading where the downstream node acts as a "client"
//! - Recording agents connecting programmatically
//!
//! # P2 implementation plan
//!
//! 1. Define `proto/signaling.proto` with `SignalingService` (streaming RPCs).
//! 2. Add `serde(tag)` annotations to `ServerMessage` / `ClientMessage`.
//! 3. Implement `SignalingServiceServer` that wraps `session::run_session`
//!    over a gRPC bidirectional stream instead of a WebSocket.
//! 4. Mount via `tonic::transport::Server` on `GatewayConfig::grpc_port`.
