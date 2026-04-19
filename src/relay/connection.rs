//! QUIC Connection Manager — manages connections to peer SFU nodes.
//!
//! - One QUIC connection per node-pair (established lazily on first stream request).
//! - QUIC keepalives maintain the connection during idle periods.
//! - Reconnection with exponential backoff (100 ms → 5 s cap).
//!
//! See `docs/data-plane/relay.md § Connection Management`.

use crate::relay::{RelayManagerApi, RelayStreamEvent};
use crate::types::{NodeId, PeerId, SfuResult};
use std::collections::HashMap;
use tokio::sync::{broadcast, RwLock};

/// Unique identifier for an active relay stream (node_id + SSRC).
#[derive(Debug, Clone, Hash, Eq, PartialEq)]
pub struct RelayStreamId {
    pub target_node: NodeId,
    pub ssrc: u32,
}

/// Manages QUIC connections to all peer SFU nodes.
pub struct RelayConnectionManager {
    local_node_id: NodeId,
    connections:   RwLock<HashMap<NodeId, RelayConnection>>,
    event_tx:      broadcast::Sender<RelayStreamEvent>,
    // TODO: quinn::Endpoint (TLS + QUIC config)
    // TODO: Reconnection backoff state per node
}

struct RelayConnection {
    _peer_node_id: NodeId,
    streams:       HashMap<u32, RelayStreamState>,
    state:         ConnectionState,
    // TODO: quinn::Connection handle
    // TODO: Idle timer (close connection if no streams for 30 s)
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum ConnectionState {
    Connecting,
    Active,
    Reconnecting,
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum RelayStreamState {
    Opening,
    Active,
    Draining,
    Stalled,
    Failed,
    Expired,
}

impl RelayConnectionManager {
    pub fn new(local_node_id: NodeId) -> Self {
        let (event_tx, _) = broadcast::channel(256);
        Self {
            local_node_id,
            connections: RwLock::new(HashMap::new()),
            event_tx,
        }
    }
}

#[async_trait::async_trait]
impl RelayManagerApi for RelayConnectionManager {
    async fn open_relay_stream(
        &self,
        target_node: &NodeId,
        ssrc: u32,
        _publisher_peer_id: &PeerId,
    ) -> SfuResult<RelayStreamId> {
        // TODO: Get or create QUIC connection to target_node
        //   - If no connection exists: quinn::Endpoint::connect()
        //   - If connection is Failed: attempt reconnect with backoff
        // TODO: Open bidirectional QUIC stream
        // TODO: Send initial relay header with SSRC + PeerId
        // TODO: Register stream in connection's stream map
        // TODO: Start forwarding loop for this SSRC
        // TODO: Emit RelayStreamEvent::StreamOpened
        let _ = target_node;
        let _ = ssrc;
        todo!("Implement open_relay_stream")
    }

    async fn close_relay_stream(
        &self,
        target_node: &NodeId,
        ssrc: u32,
    ) -> SfuResult<()> {
        // TODO: Look up stream in connection's stream map
        // TODO: Send RELAY_FIN flag on the stream
        // TODO: Wait 500 ms drain window
        // TODO: Close QUIC stream
        // TODO: Remove from stream map
        // TODO: If no streams remain, start idle timer on connection
        // TODO: Emit RelayStreamEvent::StreamClosed
        let _ = (target_node, ssrc);
        todo!("Implement close_relay_stream")
    }

    async fn renew_relay_streams(
        &self,
        target_node: &NodeId,
        active_ssrcs: &[u32],
    ) -> SfuResult<()> {
        // TODO: Reset auto-close timer for each listed SSRC
        // TODO: Close any streams NOT in active_ssrcs (orphan cleanup)
        let _ = (target_node, active_ssrcs);
        todo!("Implement renew_relay_streams")
    }

    fn subscribe_stream_events(&self) -> broadcast::Receiver<RelayStreamEvent> {
        self.event_tx.subscribe()
    }
}

// TODO: Implement reconnection with exponential backoff (100ms → 5s cap)
// TODO: Implement 0-RTT session ticket reuse for fast reconnect
// TODO: Implement connection-level metrics (RTT, bytes sent/received)
