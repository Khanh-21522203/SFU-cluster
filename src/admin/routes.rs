//! Admin REST API routes built with axum.
//!
//! ## Endpoints
//!
//! | Method | Path                        | Description                       |
//! |--------|-----------------------------|-----------------------------------|
//! | GET    | `/admin/cluster`            | Full cluster snapshot             |
//! | GET    | `/admin/nodes`              | Node list with capacity           |
//! | GET    | `/admin/rooms`              | All active room IDs               |
//! | GET    | `/admin/rooms/:room_id`     | Single-room topology              |
//! | POST   | `/admin/drain/:node_id`     | Drain a node (planned migration)  |
//! | POST   | `/admin/rebalance`          | Trigger manual cluster rebalance  |
//! | POST   | `/admin/evict`              | Force-evict a single participant  |
//! | GET    | `/metrics`                  | Prometheus scrape endpoint        |
//!
//! ## Authentication
//! All `/admin/*` routes require an `Authorization: Bearer <token>` header
//! matching `ADMIN_API_TOKEN` env var (or the compiled fallback, which MUST be
//! changed in production). The `/metrics` endpoint is unauthenticated and
//! should be firewalled to the Prometheus scraper IP.
//!
//! See `docs/admin-api.md` for the full specification.

use axum::{
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use prometheus::{Encoder, TextEncoder};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::net::SocketAddr;

use crate::control::room_manager::RoomManagerApi;
use crate::state::ClusterStateStore;
use crate::types::*;

// ---------------------------------------------------------------------------
// Shared app state
// ---------------------------------------------------------------------------

pub struct AdminAppState {
    pub state_store:  Arc<dyn ClusterStateStore>,
    pub room_manager: Arc<dyn RoomManagerApi>,
    /// Admin bearer token. Read from `ADMIN_API_TOKEN` env at startup.
    pub admin_token:  String,
}

type Shared = Arc<AdminAppState>;

// ---------------------------------------------------------------------------
// Router builder
// ---------------------------------------------------------------------------

/// Build and return the axum `Router`.
///
/// Call [`serve`] to bind and run it.
pub fn build_router(state: AdminAppState) -> Router {
    let shared = Arc::new(state);

    // Prometheus endpoint — no auth.
    let public = Router::new()
        .route("/metrics", get(metrics_handler));

    // Admin endpoints — auth middleware.
    let admin = Router::new()
        .route("/admin/cluster",          get(cluster_state))
        .route("/admin/nodes",            get(list_nodes))
        .route("/admin/rooms",            get(list_rooms))
        .route("/admin/rooms/:room_id",   get(get_room))
        .route("/admin/drain/:node_id",   post(drain_node))
        .route("/admin/rebalance",        post(trigger_rebalance))
        .route("/admin/evict",            post(force_evict))
        .route_layer(middleware::from_fn_with_state(shared.clone(), auth_middleware));

    public.merge(admin).with_state(shared)
}

/// Bind and serve the admin HTTP server until the process exits.
pub async fn serve(state: AdminAppState, addr: SocketAddr) -> SfuResult<()> {
    let router = build_router(state);
    let listener = tokio::net::TcpListener::bind(addr).await
        .map_err(|e| SfuError::Internal(format!("admin bind {addr}: {e}")))?;

    tracing::info!(%addr, "Admin HTTP server listening");

    axum::serve(listener, router)
        .await
        .map_err(|e| SfuError::Internal(format!("admin server: {e}")))?;

    Ok(())
}

// ---------------------------------------------------------------------------
// Auth middleware
// ---------------------------------------------------------------------------

async fn auth_middleware(
    State(state): State<Shared>,
    headers: HeaderMap,
    request: axum::extract::Request,
    next: Next,
) -> Response {
    let token = headers
        .get("Authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "));

    match token {
        Some(t) if t == state.admin_token => next.run(request).await,
        _ => (StatusCode::UNAUTHORIZED, Json(json_err("unauthorized"))).into_response(),
    }
}

// ---------------------------------------------------------------------------
// Prometheus metrics (Gap 10)
// ---------------------------------------------------------------------------

async fn metrics_handler() -> Response {
    let encoder = TextEncoder::new();
    let families = prometheus::gather();
    let mut buf = Vec::new();
    if encoder.encode(&families, &mut buf).is_err() {
        return (StatusCode::INTERNAL_SERVER_ERROR, "metrics encode failed").into_response();
    }
    (
        StatusCode::OK,
        [(axum::http::header::CONTENT_TYPE, "text/plain; version=0.0.4")],
        buf,
    )
        .into_response()
}

// ---------------------------------------------------------------------------
// GET /admin/cluster
// ---------------------------------------------------------------------------

#[derive(Serialize)]
struct ClusterStateResponse {
    nodes:               Vec<NodeSummary>,
    snapshot_at_unix_ms: i64,
}

#[derive(Serialize)]
struct NodeSummary {
    node_id:               String,
    region:                String,
    data_center:           String,
    cpu_load_pct:          f32,
    active_streams:        u32,
    active_rooms:          u32,
    active_peers:          u32,
    egress_bandwidth_gbps: f32,
    health:                String,
}

async fn cluster_state(State(state): State<Shared>) -> impl IntoResponse {
    let snapshot = state.state_store.get_cluster_snapshot();
    let now_ms = now_unix_ms();

    let nodes = snapshot.nodes.into_iter().map(|n| NodeSummary {
        node_id:               n.node_id.0,
        region:                n.region,
        data_center:           n.data_center,
        cpu_load_pct:          n.cpu_load_pct,
        active_streams:        n.active_streams,
        active_rooms:          n.active_rooms,
        active_peers:          n.active_peers,
        egress_bandwidth_gbps: n.egress_bandwidth_gbps,
        health: match n.health {
            NodeHealth::Alive   => "ALIVE",
            NodeHealth::Suspect => "SUSPECT",
            NodeHealth::Dead    => "DEAD",
        }.to_string(),
    }).collect();

    Json(ClusterStateResponse { nodes, snapshot_at_unix_ms: now_ms })
}

// ---------------------------------------------------------------------------
// GET /admin/nodes
// ---------------------------------------------------------------------------

async fn list_nodes(State(state): State<Shared>) -> impl IntoResponse {
    let snapshot = state.state_store.get_cluster_snapshot();
    let nodes: Vec<_> = snapshot.nodes.iter().map(|n| serde_json::json!({
        "node_id":    n.node_id.0,
        "region":     n.region,
        "cpu_pct":    n.cpu_load_pct,
        "active_peers": n.active_peers,
        "health":     format!("{:?}", n.health),
    })).collect();
    Json(nodes)
}

// ---------------------------------------------------------------------------
// GET /admin/rooms
// ---------------------------------------------------------------------------

async fn list_rooms(State(_state): State<Shared>) -> impl IntoResponse {
    // Hot-tier gossip doesn't expose a "list all rooms" index — fall through to
    // a stub until the Raft state machine exposes a room list query.
    let rooms: Vec<String> = vec![];
    Json(serde_json::json!({
        "info": "Room list from Raft is a pending gap (GetAllRooms command). Subscribe to commit events for live tracking.",
        "rooms": rooms,
    }))
}

// ---------------------------------------------------------------------------
// GET /admin/rooms/:room_id
// ---------------------------------------------------------------------------

async fn get_room(
    Path(room_id): Path<String>,
    State(state): State<Shared>,
) -> impl IntoResponse {
    let rid = RoomId(room_id.clone());
    match state.state_store.get_room_topology(&rid) {
        Some(topo) => {
            let participants: Vec<_> = topo.participants.values().map(|p| serde_json::json!({
                "peer_id": p.peer_id.0,
                "node_id": p.node.0,
                "state":   format!("{:?}", p.state),
                "tracks":  p.publisher_tracks.len(),
            })).collect();
            Json(serde_json::json!({
                "room_id":      room_id,
                "version":      topo.version,
                "participants": participants,
            })).into_response()
        }
        None => (StatusCode::NOT_FOUND, Json(json_err("room not found or expired from cache"))).into_response(),
    }
}

// ---------------------------------------------------------------------------
// POST /admin/drain/:node_id
// ---------------------------------------------------------------------------

async fn drain_node(
    Path(node_id): Path<String>,
    State(state): State<Shared>,
) -> impl IntoResponse {
    let nid = NodeId(node_id.clone());
    match state.room_manager.handle_rebalancing_needed(&nid).await {
        Ok(_) => Json(serde_json::json!({ "ok": true, "node_id": node_id })).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json_err(&format!("drain failed: {e}"))),
        ).into_response(),
    }
}

// ---------------------------------------------------------------------------
// POST /admin/rebalance
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
struct RebalanceRequest {
    /// Scope to a single node; omit to evaluate the full cluster.
    node_id: Option<String>,
}

async fn trigger_rebalance(
    State(state): State<Shared>,
    Json(body): Json<RebalanceRequest>,
) -> impl IntoResponse {
    // Collect target nodes: if node_id given use that; otherwise all alive nodes.
    let nodes: Vec<NodeId> = match body.node_id {
        Some(id) => vec![NodeId(id)],
        None => state.state_store.get_cluster_snapshot().nodes.into_iter()
            .filter(|n| n.health == NodeHealth::Alive)
            .map(|n| n.node_id)
            .collect(),
    };

    let mut triggered = 0u32;
    let mut errors    = Vec::new();
    for nid in &nodes {
        match state.room_manager.handle_rebalancing_needed(nid).await {
            Ok(_)  => triggered += 1,
            Err(e) => errors.push(format!("{}: {e}", nid.0)),
        }
    }

    Json(serde_json::json!({
        "triggered": triggered,
        "errors":    errors,
    }))
}

// ---------------------------------------------------------------------------
// POST /admin/evict
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
struct EvictRequest {
    room_id: String,
    peer_id: String,
    reason:  Option<String>,
}

async fn force_evict(
    State(state): State<Shared>,
    Json(body): Json<EvictRequest>,
) -> impl IntoResponse {
    let room_id = RoomId(body.room_id.clone());
    let peer_id = PeerId(body.peer_id.clone());

    tracing::warn!(
        room_id = %room_id,
        peer_id = %peer_id,
        reason  = body.reason.as_deref().unwrap_or("(operator)"),
        "Admin: ForceEvict"
    );

    match state.room_manager.participant_leave(&room_id, &peer_id).await {
        Ok(_)  => Json(serde_json::json!({ "ok": true })).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json_err(&format!("evict failed: {e}"))),
        ).into_response(),
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn json_err(msg: &str) -> serde_json::Value {
    serde_json::json!({ "error": msg })
}

fn now_unix_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}
