//! WebSocket signaling server.
//!
//! Accepts plain TCP connections, upgrades them to WebSocket (RFC 6455),
//! and spawns one [`session::run_session`] task per connection.
//!
//! TLS termination is expected at the L4 load balancer.
//! To add `wss://` natively, wrap `TcpStream` with a `TlsAcceptor` before
//! calling `tokio_tungstenite::accept_async`.

use std::net::SocketAddr;
use std::sync::Arc;

use tokio::net::TcpListener;

use crate::control::room_manager::RoomManagerApi;
use crate::control::subscription_engine::SubscriptionEngineApi;
use crate::rpc::sfu_node_pool::SfuNodeClientPool;
use crate::types::SfuResult;

use super::notify::SessionRegistry;
use super::rate_limiter::RateLimiter;
use super::session::run_session;
use super::GatewayRuntimeConfig;

// ---------------------------------------------------------------------------
// WsGatewayServer
// ---------------------------------------------------------------------------

/// WebSocket signaling server for the Signal Gateway.
///
/// Accepts client connections on `bind_addr` and spawns one Tokio task per
/// connection to drive the [`session::SignalingSession`] state machine.
pub struct WsGatewayServer {
    pub config:     Arc<GatewayRuntimeConfig>,
    pub room_mgr:   Arc<dyn RoomManagerApi>,
    pub sfu_pool:   Arc<SfuNodeClientPool>,
    pub registry:   Arc<SessionRegistry>,
    pub rate_lim:   Arc<RateLimiter>,
    pub sub_engine: Arc<dyn SubscriptionEngineApi>,
}

impl WsGatewayServer {
    /// Start listening on `bind_addr` and accept connections indefinitely.
    ///
    /// Returns `Err` only if the socket cannot be bound.
    /// Individual connection errors are logged and skipped.
    pub async fn serve(self, bind_addr: SocketAddr) -> SfuResult<()> {
        let listener = TcpListener::bind(bind_addr).await.map_err(|e| {
            crate::types::SfuError::Internal(format!(
                "WsGatewayServer: cannot bind {bind_addr}: {e}"
            ))
        })?;

        tracing::info!(%bind_addr, "gateway: WebSocket server listening");

        loop {
            let (stream, peer_addr) = match listener.accept().await {
                Ok(pair) => pair,
                Err(e) => {
                    tracing::warn!(error = %e, "gateway: accept error — retrying");
                    continue;
                }
            };

            tracing::debug!(%peer_addr, "gateway: accepted TCP connection");

            // Upgrade to WebSocket.
            let ws_stream = match tokio_tungstenite::accept_async(stream).await {
                Ok(ws) => ws,
                Err(e) => {
                    tracing::warn!(%peer_addr, error = %e, "gateway: WS handshake failed");
                    continue;
                }
            };

            // Clone Arcs for the task.
            let config     = self.config.clone();
            let room_mgr   = self.room_mgr.clone();
            let sfu_pool   = self.sfu_pool.clone();
            let registry   = self.registry.clone();
            let rate_lim   = self.rate_lim.clone();
            let sub_engine = self.sub_engine.clone();

            tokio::spawn(async move {
                run_session(
                    ws_stream, peer_addr,
                    config, room_mgr, sfu_pool, registry, rate_lim, sub_engine,
                ).await;
            });
        }
    }
}
