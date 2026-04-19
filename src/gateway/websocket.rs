//! WebSocket signaling server.
//!
//! Handles client WebSocket connections for real-time signaling:
//! - JoinRoom / LeaveRoom
//! - IceCandidate exchange
//! - TrackAdd / TrackRemove
//! - IceRestart (server-initiated on node failure)

// TODO: Implement WebSocket server using tokio-tungstenite
// TODO: Implement message serialization (JSON or protobuf-over-ws)
// TODO: Implement connection lifecycle (Connect → Auth → InRoom → Disconnect)
// TODO: Implement server-to-client push (ICE restart, track notifications)
