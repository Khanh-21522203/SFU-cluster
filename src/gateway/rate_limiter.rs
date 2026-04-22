//! Per-room, per-peer, and per-IP rate limiting for the Signal Gateway.
//!
//! Uses a sliding-window token-bucket algorithm.
//! Limits are read from `config::GatewayConfig::rate_limit`.
//!
//! # Limits
//!
//! | Limit | Default | Config key |
//! |---|---|---|
//! | Join events per room per second | 10 | `gateway.rate_limit.join_per_room_per_sec` |
//! | ICE candidates per peer per second | 20 | `gateway.rate_limit.ice_candidates_per_sec` |
//! | Max concurrent connections per IP | 100 | `gateway.rate_limit.max_connections_per_ip` |

use dashmap::DashMap;
use std::net::IpAddr;
use std::time::Instant;

use crate::config::RateLimitConfig;
use crate::types::{PeerId, RoomId, SfuError, SfuResult};

// ---------------------------------------------------------------------------
// Token bucket
// ---------------------------------------------------------------------------

/// Leaky-bucket rate limiter entry.
#[derive(Debug)]
struct TokenBucket {
    /// Current token count (fractional).
    tokens:       f64,
    /// Maximum tokens (= rate per second).
    capacity:     f64,
    /// Last refill timestamp.
    last_refill:  Instant,
}

impl TokenBucket {
    fn new(capacity: f64) -> Self {
        Self { tokens: capacity, capacity, last_refill: Instant::now() }
    }

    /// Refill proportionally to elapsed time, then consume one token.
    ///
    /// Returns `true` if a token was available.
    fn try_consume(&mut self) -> bool {
        let now = Instant::now();
        let elapsed = now.duration_since(self.last_refill).as_secs_f64();
        self.last_refill = now;

        // Refill: add `capacity * elapsed` tokens (capped at `capacity`).
        self.tokens = (self.tokens + self.capacity * elapsed).min(self.capacity);

        if self.tokens >= 1.0 {
            self.tokens -= 1.0;
            true
        } else {
            false
        }
    }
}

// ---------------------------------------------------------------------------
// RateLimiter
// ---------------------------------------------------------------------------

/// Thread-safe rate limiter for the Signal Gateway.
///
/// All maps use `DashMap` for concurrent access without a global lock.
pub struct RateLimiter {
    /// Token buckets for `JoinRoom` events, keyed by `RoomId`.
    join_buckets:      DashMap<RoomId, TokenBucket>,
    /// Token buckets for `IceCandidate` events, keyed by `PeerId`.
    candidate_buckets: DashMap<PeerId, TokenBucket>,
    /// Active connection counts per source IP.
    conn_counts:       DashMap<IpAddr, u32>,

    // Config
    join_capacity:      f64,
    candidate_capacity: f64,
    max_conns_per_ip:   u32,
}

impl RateLimiter {
    /// Create a `RateLimiter` from the gateway rate-limit configuration.
    pub fn new(cfg: &RateLimitConfig) -> Self {
        Self {
            join_buckets:      DashMap::new(),
            candidate_buckets: DashMap::new(),
            conn_counts:       DashMap::new(),
            join_capacity:      cfg.join_per_room_per_sec as f64,
            candidate_capacity: cfg.ice_candidates_per_sec as f64,
            max_conns_per_ip:   cfg.max_connections_per_ip,
        }
    }

    /// Check if a `JoinRoom` event is allowed for the given room.
    ///
    /// Returns `SfuError::RateLimited` if the room's join rate is exceeded.
    pub fn check_join(&self, room_id: &RoomId) -> SfuResult<()> {
        let mut entry = self
            .join_buckets
            .entry(room_id.clone())
            .or_insert_with(|| TokenBucket::new(self.join_capacity));

        if entry.try_consume() {
            Ok(())
        } else {
            tracing::warn!(%room_id, "rate_limiter: join rate exceeded");
            Err(SfuError::RateLimited(format!(
                "join rate exceeded for room {room_id}"
            )))
        }
    }

    /// Check if an `IceCandidate` event is allowed for the given peer.
    ///
    /// Returns `SfuError::RateLimited` if the peer's candidate rate is exceeded.
    pub fn check_ice_candidate(&self, peer_id: &PeerId) -> SfuResult<()> {
        let mut entry = self
            .candidate_buckets
            .entry(peer_id.clone())
            .or_insert_with(|| TokenBucket::new(self.candidate_capacity));

        if entry.try_consume() {
            Ok(())
        } else {
            tracing::warn!(%peer_id, "rate_limiter: ICE candidate rate exceeded");
            Err(SfuError::RateLimited(format!(
                "ICE candidate rate exceeded for peer {peer_id}"
            )))
        }
    }

    /// Register a new connection from `ip`, enforcing the per-IP connection cap.
    ///
    /// Returns `SfuError::RateLimited` if `max_connections_per_ip` is reached.
    /// On success, the caller **must** call `decrement_conns` on disconnect.
    pub fn increment_conns(&self, ip: IpAddr) -> SfuResult<()> {
        let mut count = self.conn_counts.entry(ip).or_insert(0);
        if *count >= self.max_conns_per_ip {
            tracing::warn!(%ip, "rate_limiter: max connections per IP exceeded");
            return Err(SfuError::RateLimited(format!(
                "max connections exceeded for IP {ip}"
            )));
        }
        *count += 1;
        Ok(())
    }

    /// Decrement the connection count for `ip`.
    ///
    /// Safe to call even if the count is already 0 (no-op).
    pub fn decrement_conns(&self, ip: IpAddr) {
        if let Some(mut count) = self.conn_counts.get_mut(&ip) {
            if *count > 0 {
                *count -= 1;
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::RateLimitConfig;

    fn cfg() -> RateLimitConfig {
        RateLimitConfig {
            join_per_room_per_sec:  2,
            ice_candidates_per_sec: 3,
            max_connections_per_ip: 2,
        }
    }

    #[test]
    fn join_rate_within_burst_passes() {
        let rl = RateLimiter::new(&cfg());
        let room = RoomId("r1".into());
        // Starts with full bucket (capacity = 2), so first 2 calls pass.
        assert!(rl.check_join(&room).is_ok());
        assert!(rl.check_join(&room).is_ok());
        // Third call immediately is rejected.
        assert!(rl.check_join(&room).is_err());
    }

    #[test]
    fn ice_candidate_rate_limited() {
        let rl = RateLimiter::new(&cfg());
        let peer = PeerId("p1".into());
        for _ in 0..3 {
            assert!(rl.check_ice_candidate(&peer).is_ok());
        }
        assert!(rl.check_ice_candidate(&peer).is_err());
    }

    #[test]
    fn connection_count_enforced() {
        let rl = RateLimiter::new(&cfg());
        let ip: IpAddr = "127.0.0.1".parse().unwrap();
        assert!(rl.increment_conns(ip).is_ok());
        assert!(rl.increment_conns(ip).is_ok());
        assert!(rl.increment_conns(ip).is_err()); // at cap
        rl.decrement_conns(ip);
        assert!(rl.increment_conns(ip).is_ok()); // slot freed
    }
}
