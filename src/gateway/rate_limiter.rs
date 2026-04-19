//! Per-room, per-IP rate limiting for the Signal Gateway.
//!
//! Limits from config:
//! - join_per_room_per_sec:  10  (default)
//! - ice_candidates_per_sec: 20  (default)
//! - max_connections_per_ip: 100 (default)

// TODO: Implement token-bucket or sliding-window rate limiter
// TODO: Implement per-room limits (keyed by RoomId)
// TODO: Implement per-IP limits (keyed by client IP)
// TODO: Emit metrics: sfu_gateway_rate_limited_total
