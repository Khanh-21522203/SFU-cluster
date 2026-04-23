//! Signaling session state machine.
//!
//! Each WebSocket connection runs one [`SignalingSession`] which drives the
//! peer through the following lifecycle:
//!
//! ```text
//! Connected → Authenticated { token } → InRoom { room_id, peer_id, node_id }
//!                                     ↙ (LeaveRoom or disconnect)
//!                           Authenticated
//! ```
//!
//! The main loop reads `ClientMessage`s from the WebSocket and dispatches them.
//! A separate writer task drains `ServerMessage`s from an mpsc channel and
//! sends them to the WebSocket sink — enabling server-push (IceRestart, etc.).

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use tokio::sync::mpsc;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::WebSocketStream;
use tokio::net::TcpStream;

use crate::control::room_manager::{JoinResponse, RoomManagerApi};
use crate::control::subscription_engine::SubscriptionEngineApi;
use crate::rpc::sfu_node_pool::SfuNodeClientPool;
use crate::types::{NodeId, PeerId, RoomId, SfuError, TrackId, LayerConfig};

use super::auth::{validate_jwt, AuthToken};
use super::notify::{ClientMessage, ServerMessage, SessionRegistry};
use super::rate_limiter::RateLimiter;
use super::GatewayRuntimeConfig;

// ---------------------------------------------------------------------------
// Session state machine
// ---------------------------------------------------------------------------

/// State of a single signaling connection.
enum SessionState {
    /// TCP/WS established; not yet authenticated.
    Connected,
    /// JWT validated; not yet in a room.
    Authenticated { token: AuthToken },
    /// Placed in a room; ICE negotiation in progress or complete.
    InRoom {
        token:   AuthToken,
        room_id: RoomId,
        peer_id: PeerId,
        /// ID of the SFU node hosting this peer (used for ICE candidate relay).
        node_id: NodeId,
    },
}

impl SessionState {
    fn auth_token(&self) -> Option<&AuthToken> {
        match self {
            SessionState::Authenticated { token }         => Some(token),
            SessionState::InRoom      { token, .. }       => Some(token),
            SessionState::Connected                        => None,
        }
    }
}

// ---------------------------------------------------------------------------
// SignalingSession
// ---------------------------------------------------------------------------

/// Idle time after which the connection is dropped.
const IDLE_TIMEOUT: Duration = Duration::from_secs(30);

/// mpsc channel depth for server-push messages per session.
const PUSH_CHANNEL_DEPTH: usize = 64;

/// Runs a single WebSocket signaling connection to completion.
///
/// This function should be `tokio::spawn`-ed per accepted connection.
pub async fn run_session(
    ws_stream:  WebSocketStream<TcpStream>,
    peer_addr:  SocketAddr,
    config:     Arc<GatewayRuntimeConfig>,
    room_mgr:   Arc<dyn RoomManagerApi>,
    sfu_pool:   Arc<SfuNodeClientPool>,
    registry:   Arc<SessionRegistry>,
    rate_lim:   Arc<RateLimiter>,
    sub_engine: Arc<dyn SubscriptionEngineApi>,
) {
    let peer_ip = peer_addr.ip();

    // Enforce per-IP connection limit.
    if let Err(e) = rate_lim.increment_conns(peer_ip) {
        tracing::warn!(%peer_addr, error = %e, "gateway: connection rejected (rate limit)");
        return;
    }

    tracing::debug!(%peer_addr, "gateway: session started");

    // Split the WebSocket into sink (write) and stream (read).
    let (mut ws_sink, mut ws_stream) = ws_stream.split();

    // Create a bounded channel for server-push messages.
    let (push_tx, mut push_rx) = mpsc::channel::<ServerMessage>(PUSH_CHANNEL_DEPTH);

    // Writer task: drains push_rx → WebSocket sink.
    let writer_task = tokio::spawn(async move {
        while let Some(msg) = push_rx.recv().await {
            let json = match serde_json::to_string(&msg) {
                Ok(j) => j,
                Err(e) => {
                    tracing::error!(error = %e, "gateway writer: JSON encode error");
                    continue;
                }
            };
            if ws_sink.send(Message::Text(json)).await.is_err() {
                break; // WS closed
            }
        }
        // Flush and close on exit.
        let _ = ws_sink.close().await;
    });

    // ── Main session loop ─────────────────────────────────────────────────────
    let mut state = SessionState::Connected;
    let mut registered_in_room: Option<(RoomId, PeerId)> = None;

    'session: loop {
        // Wait for the next WebSocket message, with idle timeout.
        let ws_msg = match timeout(IDLE_TIMEOUT, ws_stream.next()).await {
            Err(_) => {
                tracing::info!(%peer_addr, "gateway: idle timeout — closing");
                break 'session;
            }
            Ok(None) => {
                tracing::debug!(%peer_addr, "gateway: client disconnected");
                break 'session;
            }
            Ok(Some(Err(e))) => {
                tracing::debug!(%peer_addr, error = %e, "gateway: WS error");
                break 'session;
            }
            Ok(Some(Ok(msg))) => msg,
        };

        // Only process Text frames; ignore Ping/Pong/Binary/Close.
        let text = match ws_msg {
            Message::Text(t) => t,
            Message::Close(_) => break 'session,
            _ => continue,
        };

        // Deserialize the client message.
        let client_msg: ClientMessage = match serde_json::from_str(&text) {
            Ok(m) => m,
            Err(e) => {
                tracing::warn!(%peer_addr, error = %e, "gateway: invalid JSON — ignoring");
                let _ = push_tx.try_send(ServerMessage::Error {
                    code: 400,
                    message: format!("invalid message: {e}"),
                });
                continue;
            }
        };

        // ── Dispatch ─────────────────────────────────────────────────────────
        match client_msg {
            // ── Authenticate ──────────────────────────────────────────────────
            ClientMessage::Authenticate { token } => {
                if state.auth_token().is_some() {
                    // Already authenticated — re-auth is ignored.
                    let _ = push_tx.try_send(ServerMessage::AuthOk);
                    continue;
                }
                match validate_jwt(&token, &config.jwt_secret) {
                    Ok(claims) => {
                        tracing::info!(
                            %peer_addr,
                            peer_id = %claims.peer_id,
                            "gateway: authenticated"
                        );
                        state = SessionState::Authenticated { token: claims };
                        let _ = push_tx.try_send(ServerMessage::AuthOk);
                    }
                    Err(e) => {
                        tracing::warn!(%peer_addr, error = %e, "gateway: auth failed");
                        let _ = push_tx.try_send(ServerMessage::Error {
                            code:    401,
                            message: e.to_string(),
                        });
                        break 'session; // Close on auth failure.
                    }
                }
            }

            // ── JoinRoom ──────────────────────────────────────────────────────
            ClientMessage::JoinRoom { room_id, peer_id, offer_sdp } => {
                let token = match state.auth_token() {
                    Some(t) => t.clone(),
                    None => {
                        let _ = push_tx.try_send(ServerMessage::Error {
                            code: 401, message: "not authenticated".into(),
                        });
                        break 'session;
                    }
                };
                if matches!(state, SessionState::InRoom { .. }) {
                    let _ = push_tx.try_send(ServerMessage::Error {
                        code: 409, message: "already in a room — leave first".into(),
                    });
                    continue;
                }

                let room_id = RoomId(room_id);
                let peer_id = PeerId(peer_id);

                // Room scope check: JWT may restrict to a specific room.
                if let Some(ref allowed) = token.room_id {
                    if *allowed != room_id {
                        let _ = push_tx.try_send(ServerMessage::Error {
                            code: 403,
                            message: format!("JWT room scope mismatch: {allowed}"),
                        });
                        break 'session;
                    }
                }

                // Rate limit check.
                if let Err(e) = rate_lim.check_join(&room_id) {
                    let _ = push_tx.try_send(ServerMessage::Error {
                        code: 429, message: e.to_string(),
                    });
                    continue;
                }

                // Detect the primary media kind from the SDP offer
                // "m=audio" / "m=video" section lines. If both present (BUNDLE),
                // Video takes priority since audio is always co-transported.
                let publishing = {
                    let has_video = offer_sdp.lines()
                        .any(|l| l.trim_start().starts_with("m=video"));
                    let has_audio = offer_sdp.lines()
                        .any(|l| l.trim_start().starts_with("m=audio"));
                    if has_video {
                        crate::types::MediaKind::Video
                    } else if has_audio {
                        crate::types::MediaKind::Audio
                    } else {
                        crate::types::MediaKind::Video // default for tests with empty SDP
                    }
                };

                // Call Room Manager.
                let peer_info = crate::types::PeerInfo {
                    peer_id:    peer_id.clone(),
                    region:     String::new(),
                    publishing,
                };
                match room_mgr.participant_join(&room_id, peer_info, offer_sdp).await {
                    Ok(JoinResponse { answer_sdp, ice_candidates, node_id }) => {
                        tracing::info!(
                            %room_id, %peer_id, %node_id,
                            "gateway: participant joined"
                        );
                        // Register in session registry for push notifications.
                        registry.register(&room_id, peer_id.clone(), push_tx.clone());
                        registered_in_room = Some((room_id.clone(), peer_id.clone()));

                        state = SessionState::InRoom {
                            token,
                            room_id,
                            peer_id,
                            node_id,
                        };
                        let _ = push_tx.try_send(ServerMessage::JoinResponse {
                            answer_sdp,
                            ice_candidates,
                        });
                    }
                    Err(e) => {
                        tracing::warn!(%room_id, %peer_id, error = %e, "gateway: join failed");
                        let (code, msg) = map_error(&e);
                        let _ = push_tx.try_send(ServerMessage::Error { code, message: msg });
                    }
                }
            }

            // ── IceCandidate ──────────────────────────────────────────────────
            ClientMessage::IceCandidate { candidate } => {
                if let SessionState::InRoom { ref peer_id, ref node_id, .. } = state {
                    // Rate limit check.
                    if let Err(e) = rate_lim.check_ice_candidate(peer_id) {
                        let _ = push_tx.try_send(ServerMessage::Error {
                            code: 429, message: e.to_string(),
                        });
                        continue;
                    }
                    // Forward candidate to the SFU node (best-effort, non-blocking).
                    let pool    = sfu_pool.clone();
                    let nid     = node_id.clone();
                    let pid     = peer_id.clone();
                    let cand    = candidate.clone();
                    tokio::spawn(async move {
                        match pool.get_or_connect(&nid).await {
                            Ok(client) => {
                                if let Err(e) = client.add_ice_candidate(&pid, &cand).await {
                                    tracing::warn!(%pid, error = %e,
                                        "gateway: AddIceCandidate RPC failed");
                                }
                            }
                            Err(e) => {
                                tracing::warn!(%nid, error = %e,
                                    "gateway: no SFU client for ICE candidate");
                            }
                        }
                    });
                } else {
                    let _ = push_tx.try_send(ServerMessage::Error {
                        code: 409, message: "not in a room".into(),
                    });
                }
            }

            // ── LeaveRoom ─────────────────────────────────────────────────────
            ClientMessage::LeaveRoom => {
                if let SessionState::InRoom { ref token, ref room_id, ref peer_id, .. } = state {
                    let tkn = token.clone();
                    if let Err(e) = room_mgr.participant_leave(room_id, peer_id).await {
                        tracing::warn!(%room_id, %peer_id, error = %e, "gateway: leave failed");
                    }
                    registry.unregister(room_id, peer_id);
                    registered_in_room = None;
                    state = SessionState::Authenticated { token: tkn };
                }
            }

            // ── UpdateSubscription ────────────────────────────────────────
            ClientMessage::UpdateSubscription { config: sub_cfg } => {
                if let SessionState::InRoom { ref node_id, ref peer_id, .. } = state {
                    // Extract a (track_id, layer) hint from the first entry in config.
                    // The full layer selection is driven by BWE; this provides an
                    // explicit override when the client requests a specific quality.
                    if let Some((track_id_str, layer)) = sub_cfg.as_object()
                        .and_then(|m| m.iter().next())
                        .and_then(|(k, v)| {
                            let spatial  = v.get("spatial").and_then(|x| x.as_u64()).unwrap_or(2) as u8;
                            let temporal = v.get("temporal").and_then(|x| x.as_u64()).unwrap_or(2) as u8;
                            Some((k.clone(), LayerConfig { spatial, temporal }))
                        })
                    {
                        let se  = Arc::clone(&sub_engine);
                        let nid = node_id.clone();
                        let pid = peer_id.clone();
                        let tid = TrackId(track_id_str);
                        tokio::spawn(async move {
                            if let Err(e) = se.update_layer_hint(&nid, &pid, &tid, layer).await {
                                tracing::warn!(error = %e, "gateway: update_layer_hint failed");
                            }
                        });
                    }
                } else {
                    let _ = push_tx.try_send(ServerMessage::Error {
                        code: 409, message: "not in a room".into(),
                    });
                }
            }
        }
    }

    // ── Cleanup ───────────────────────────────────────────────────────────────
    // On disconnect, if peer was InRoom, evict them from the room.
    if let Some((room_id, peer_id)) = registered_in_room {
        tracing::info!(%room_id, %peer_id, "gateway: session dropped — evicting from room");
        let _ = room_mgr.participant_leave(&room_id, &peer_id).await;
        registry.unregister(&room_id, &peer_id);
    }
    rate_lim.decrement_conns(peer_ip);
    writer_task.abort();

    tracing::debug!(%peer_addr, "gateway: session ended");
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Map an `SfuError` to a (HTTP-status-like code, message) pair for clients.
fn map_error(e: &SfuError) -> (u16, String) {
    match e {
        SfuError::RoomNotFound(_)  => (404, e.to_string()),
        SfuError::RoomFull         => (409, e.to_string()),
        SfuError::NoCapacity       => (503, e.to_string()),
        SfuError::RateLimited(_)   => (429, e.to_string()),
        SfuError::AuthError(_)     => (401, e.to_string()),
        _                          => (500, e.to_string()),
    }
}
