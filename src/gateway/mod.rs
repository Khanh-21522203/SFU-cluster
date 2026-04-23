//! Signal Gateway — WebSocket and gRPC signaling server.
//!
//! Entry point for all client interactions. Handles authentication,
//! rate limiting, and routes signaling messages to the Room Manager.
//!
//! See [`docs/components.md § Signal Gateway`].
//!
//! # Architecture
//!
//! ```text
//! Client (WS)
//!   └─ WsGatewayServer (websocket.rs)
//!        └─ run_session (session.rs)   ← one task per connection
//!             ├─ auth::validate_jwt     ← auth.rs
//!             ├─ RateLimiter            ← rate_limiter.rs
//!             ├─ RoomManagerApi         ← JoinRoom / LeaveRoom
//!             └─ SfuNodeClientPool      ← IceCandidate forward
//!
//! Room Manager (broadcast) → NotifyDispatcher → SessionRegistry → client push
//! ```

pub mod auth;
pub mod client;
pub mod grpc;
pub mod notify;
pub mod rate_limiter;
pub mod session;
pub mod websocket;

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;

use crate::config::GatewayConfig;
use crate::control::room_manager::RoomManagerApi;
use crate::control::subscription_engine::SubscriptionEngineApi;
use crate::rpc::sfu_node_pool::SfuNodeClientPool;
use crate::types::{RoomEvent, SfuResult};

pub use notify::{ClientMessage, NotifyDispatcher, ServerMessage, SessionRegistry};

// ---------------------------------------------------------------------------
// GatewayRuntimeConfig
// ---------------------------------------------------------------------------

/// Runtime configuration for the Signal Gateway.
///
/// Constructed from [`GatewayConfig`] (TOML) by decoding the JWT secret.
pub struct GatewayRuntimeConfig {
    /// Decoded HMAC-SHA256 key bytes. Empty = dev-mode bypass.
    pub jwt_secret:      Vec<u8>,
    /// Rate-limit parameters.
    pub rate_limits:     crate::config::RateLimitConfig,
    /// WebSocket bind address.
    pub ws_bind:         SocketAddr,
}

impl GatewayRuntimeConfig {
    /// Build from TOML config, hex-decoding the JWT secret.
    ///
    /// If `jwt_secret_hex` is empty the secret is set to an empty `Vec`
    /// (auth-bypass mode — a warning is logged at first validation).
    pub fn from_config(cfg: &GatewayConfig) -> Self {
        let jwt_secret = if cfg.jwt_secret_hex.is_empty() {
            Vec::new()
        } else {
            // Decode hex string ("deadbeef…") → bytes.
            (0..cfg.jwt_secret_hex.len())
                .step_by(2)
                .filter_map(|i| {
                    u8::from_str_radix(&cfg.jwt_secret_hex[i..i + 2], 16).ok()
                })
                .collect()
        };

        let ws_bind = SocketAddr::new(
            IpAddr::V4(Ipv4Addr::UNSPECIFIED),
            cfg.websocket_port,
        );

        Self {
            jwt_secret,
            rate_limits: cfg.rate_limit.clone(),
            ws_bind,
        }
    }
}

// ---------------------------------------------------------------------------
// spawn — top-level entry point
// ---------------------------------------------------------------------------

/// Spawn all gateway services (WebSocket + NotifyDispatcher) and return.
///
/// # Parameters
/// - `config`     — runtime gateway config
/// - `room_mgr`   — Room Manager handle (shared with control plane)
/// - `sfu_pool`   — SFU node gRPC connection pool
/// - `event_rx`   — subscribe end of the Room Manager's event broadcast
/// - `sub_engine` — Subscription Engine for UpdateSubscription layer hints
pub async fn spawn(
    config:     GatewayRuntimeConfig,
    room_mgr:   Arc<dyn RoomManagerApi>,
    sfu_pool:   Arc<SfuNodeClientPool>,
    event_rx:   tokio::sync::broadcast::Receiver<RoomEvent>,
    sub_engine: Arc<dyn SubscriptionEngineApi>,
) -> SfuResult<()> {
    let config   = Arc::new(config);
    let registry = Arc::new(SessionRegistry::new());
    let rate_lim = Arc::new(rate_limiter::RateLimiter::new(&config.rate_limits));

    // Start the notify dispatcher (room events → client push).
    let dispatcher = NotifyDispatcher::new(registry.clone(), event_rx);
    tokio::spawn(async move { dispatcher.run().await });

    // Start the WebSocket server (blocks until the listener errors).
    let ws_addr = config.ws_bind;
    websocket::WsGatewayServer {
        config,
        room_mgr,
        sfu_pool,
        registry,
        rate_lim,
        sub_engine,
    }
    .serve(ws_addr)
    .await
}
