//! Inter-SFU QUIC Relay Protocol.
//!
//! Provides stream-multiplexed, low-latency media relay between SFU nodes
//! using QUIC (quinn). One QUIC connection per node-pair, one bidirectional
//! stream per SSRC.
//!
//! # Import Rule (ENFORCED BY CODE REVIEW)
//!
//! This module MUST NOT import `crate::control`. The Subscription Engine
//! tells this module when to open/close streams via the `RelayManagerApi` trait.
//!
//! See `docs/data-plane/relay.md` for full specification.

pub mod connection;
pub mod stream;
pub mod framing;
pub mod backpressure;
pub mod health;
pub mod tls;

pub use connection::RelayConnectionManager;
pub use framing::{RelayPacketHeader, RelayPacket};
pub use health::run_health_checker;
pub use tls::ClusterCert;

use crate::types::{NodeId, PeerId, SfuResult};
use tokio::sync::broadcast;

/// Unique identifier for an active relay stream (target node + SSRC).
#[derive(Debug, Clone, Hash, Eq, PartialEq)]
pub struct RelayStreamId {
    pub target_node: NodeId,
    pub ssrc:        u32,
}

/// Events emitted by the relay layer for the control plane to observe.
#[derive(Debug, Clone)]
pub enum RelayStreamEvent {
    /// A relay stream has been established and is forwarding packets.
    StreamOpened { target_node: NodeId, ssrc: u32 },
    /// A relay stream has been closed (graceful RELAY_FIN).
    StreamClosed { target_node: NodeId, ssrc: u32 },
    /// A relay stream has stalled (backpressure > 2 s).
    StreamStalled { target_node: NodeId, ssrc: u32 },
    /// A relay stream has failed (backpressure > threshold or QUIC error).
    StreamFailed { target_node: NodeId, ssrc: u32, reason: String },
    /// QUIC connection to a node was lost and is reconnecting.
    ConnectionLost { target_node: NodeId },
    /// QUIC connection to a node was re-established.
    ConnectionRestored { target_node: NodeId },
}

/// Trait defining the relay manager's API consumed by the control plane.
///
/// The Subscription Engine calls these methods to manage relay streams.
/// The implementation lives in `connection.rs`.
#[async_trait::async_trait]
pub trait RelayManagerApi: Send + Sync {
    /// Open a relay stream for a specific SSRC to a target node.
    async fn open_relay_stream(
        &self,
        target_node: &NodeId,
        ssrc: u32,
        publisher_peer_id: &PeerId,
    ) -> SfuResult<RelayStreamId>;

    /// Close a relay stream. Sends RELAY_FIN and waits for 500 ms drain.
    async fn close_relay_stream(
        &self,
        target_node: &NodeId,
        ssrc: u32,
    ) -> SfuResult<()>;

    /// Renew relay streams to prevent auto-close (20 s deadline).
    /// Called every 10 s by the Subscription Engine.
    async fn renew_relay_streams(
        &self,
        target_node: &NodeId,
        active_ssrcs: &[u32],
    ) -> SfuResult<()>;

    /// Subscribe to relay stream lifecycle events.
    fn subscribe_stream_events(&self) -> broadcast::Receiver<RelayStreamEvent>;
}
