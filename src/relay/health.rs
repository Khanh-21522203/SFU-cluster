//! Relay connection health checker.
//!
//! Runs a periodic loop that inspects each active QUIC connection's RTT and
//! determines whether it is degraded or lost.
//!
//! See `docs/data-plane/relay.md § Failure Modes and Recovery`.

use std::sync::Arc;
use std::time::Duration;

use crate::relay::connection::RelayConnectionManager;
use crate::relay::{RelayManagerApi, RelayStreamEvent};

/// Health check interval: ping every 5 seconds.
pub const HEALTH_CHECK_INTERVAL: Duration = Duration::from_secs(5);

/// Maximum acceptable RTT before logging a warning.
pub const MAX_RTT_MS: u64 = 500;

/// Run the health checker loop.
///
/// Inspects every active QUIC connection's RTT via
/// `RelayConnectionManager::connection_rtt_snapshot()`.
///
/// Stops when the manager's event channel is fully closed.
pub async fn run_health_checker(mgr: Arc<RelayConnectionManager>) {
    let mut interval = tokio::time::interval(HEALTH_CHECK_INTERVAL);
    let mut events   = mgr.subscribe_stream_events();

    loop {
        tokio::select! {
            _ = interval.tick() => {
                check_all_connections(&mgr).await;
            }
            // Stop if the broadcast channel is closed (manager dropped).
            result = events.recv() => {
                if let Err(tokio::sync::broadcast::error::RecvError::Closed) = result {
                    tracing::debug!("relay health checker: event channel closed — stopping");
                    return;
                }
                // Other events (Lagged, normal messages) are ignored here.
            }
        }
    }
}

async fn check_all_connections(mgr: &RelayConnectionManager) {
    for (node_id, rtt) in mgr.connection_rtt_snapshot().await {
        let rtt_ms = rtt.as_millis() as u64;

        if rtt_ms > MAX_RTT_MS {
            tracing::warn!(
                target_node = %node_id,
                rtt_ms,
                max = MAX_RTT_MS,
                "relay: high RTT to peer node"
            );
        } else {
            tracing::trace!(target_node = %node_id, rtt_ms, "relay: health OK");
        }
    }
}

// ---------------------------------------------------------------------------
// Unit tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn health_check_interval_is_reasonable() {
        assert!(HEALTH_CHECK_INTERVAL.as_secs() >= 1);
        assert!(HEALTH_CHECK_INTERVAL.as_secs() <= 30);
    }

    #[test]
    fn max_rtt_threshold_is_reasonable() {
        assert!(MAX_RTT_MS >= 100);
        assert!(MAX_RTT_MS <= 2000);
    }
}
