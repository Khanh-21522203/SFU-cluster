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

/// Sender end of the relay-alert channel.
///
/// Carries `(node_id, rtt_ms)` pairs for degraded connections.
/// The Node Health Monitor subscribes to this channel and can mark nodes Suspect.
pub type RelayAlertSender = tokio::sync::mpsc::Sender<(crate::types::NodeId, u64)>;

/// Run the health checker loop.
///
/// Inspects every active QUIC connection's RTT via
/// `RelayConnectionManager::connection_rtt_snapshot()`.
///
/// When a connection exceeds `MAX_RTT_MS`, a `(NodeId, rtt_ms)` pair is sent
/// on `alert_tx` (if provided) so the Node Health Monitor can act.
///
/// Stops when the manager's event channel is fully closed.
pub async fn run_health_checker(
    mgr:      Arc<RelayConnectionManager>,
    alert_tx: Option<RelayAlertSender>,
) {
    let mut interval = tokio::time::interval(HEALTH_CHECK_INTERVAL);
    let mut events   = mgr.subscribe_stream_events();

    loop {
        tokio::select! {
            _ = interval.tick() => {
                check_all_connections(&mgr, alert_tx.as_ref()).await;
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

async fn check_all_connections(
    mgr:      &RelayConnectionManager,
    alert_tx: Option<&RelayAlertSender>,
) {
    for (node_id, rtt) in mgr.connection_rtt_snapshot().await {
        let rtt_ms = rtt.as_millis() as u64;

        if rtt_ms > MAX_RTT_MS {
            tracing::warn!(
                target_node = %node_id,
                rtt_ms,
                max = MAX_RTT_MS,
                "relay: high RTT to peer node"
            );
            // Alert the Node Health Monitor so it can mark this peer Suspect.
            if let Some(tx) = alert_tx {
                // Non-blocking: drop the alert if the channel is full rather than
                // stalling the health-check loop.
                if tx.try_send((node_id.clone(), rtt_ms)).is_err() {
                    tracing::warn!(
                        target_node = %node_id,
                        "relay: alert channel full — health alert dropped"
                    );
                }
            }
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
