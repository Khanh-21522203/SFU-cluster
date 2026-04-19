//! Relay health checker.
//!
//! Pings each QUIC connection every 5 seconds to verify liveness.
//! If a connection fails health checks, it is marked for reconnection.
//!
//! See `docs/data-plane/relay.md § Health Checking`.

use std::time::Duration;

/// Health check interval.
pub const HEALTH_CHECK_INTERVAL: Duration = Duration::from_secs(5);

/// Maximum acceptable RTT before the connection is considered degraded.
pub const MAX_RTT_MS: u64 = 500;

// TODO: Implement health check loop:
//   1. For each active QUIC connection:
//      a. Send QUIC ping
//      b. Measure RTT
//      c. If RTT > MAX_RTT_MS, log warning
//      d. If ping fails, mark connection for reconnection
//   2. Sleep HEALTH_CHECK_INTERVAL
//   3. Repeat

// TODO: Emit RelayStreamEvent::ConnectionLost when health check fails
// TODO: Update sfu_relay_rtt_ms histogram metric
