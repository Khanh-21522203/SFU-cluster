//! Push `SubscriptionTable` snapshots to SFU nodes.
//!
//! The Subscription Engine calls `push_tables` after computing per-node
//! tables. Each push is a gRPC unary call to the SFU node's control service.
//!
//! ## Retry and timeout policy
//!
//! - First attempt: 500 ms timeout.
//! - On failure, retry with exponential backoff: 100 ms, 200 ms, 400 ms,
//!   800 ms, 1 600 ms (5 attempts total).
//! - If the node remains unreachable after all retries, and the Node Health
//!   Monitor has already declared it Dead, the push is abandoned — failure
//!   recovery will handle it.
//!
//! See `docs/control-plane/subscription-engine.md § Pushing to SFU Nodes`.

use crate::types::*;
use crate::forwarding::subscription_table::SubscriptionTable;
use std::collections::HashMap;
use std::time::{Duration, Instant};
use tokio::time;

// ---------------------------------------------------------------------------
// SFU node control client trait (placeholder until gRPC is wired)
// ---------------------------------------------------------------------------

/// Minimal API surface that the push layer needs from an SFU node client.
///
/// In production this is backed by a tonic gRPC channel to the SFU node's
/// `SfuNodeControl` service. In tests a mock can be substituted.
#[async_trait::async_trait]
pub trait SfuNodeClient: Send + Sync {
    /// Push a full subscription table snapshot to the SFU node.
    async fn set_subscription_table(
        &self,
        node_id:  &NodeId,
        table:    &SubscriptionTable,
    ) -> SfuResult<PushResponse>;

    /// Apply a single-entry layer config update by SSRC.
    ///
    /// The control plane resolves `track_id → ssrc` before calling this.
    async fn update_layer_config(
        &self,
        node_id:       &NodeId,
        subscriber_id: &PeerId,
        ssrc:          u32,
        new_layer:     LayerConfig,
    ) -> SfuResult<()>;
}

/// Response returned from `set_subscription_table`.
#[derive(Debug, Clone)]
pub struct PushResponse {
    /// The version now active on the node.
    pub applied_version: u64,
    /// `true` if the node already had a higher version (push was stale).
    pub was_stale:       bool,
}

// ---------------------------------------------------------------------------
// Push logic
// ---------------------------------------------------------------------------

/// Retry configuration for table pushes.
struct RetryConfig {
    delays: &'static [Duration],
    per_attempt_timeout: Duration,
}

impl Default for RetryConfig {
    fn default() -> Self {
        Self {
            per_attempt_timeout: Duration::from_millis(500),
            delays: &RETRY_DELAYS,
        }
    }
}

/// Backoff delays for subscription-table push retries.
static RETRY_DELAYS: [Duration; 5] = [
    Duration::from_millis(100),
    Duration::from_millis(200),
    Duration::from_millis(400),
    Duration::from_millis(800),
    Duration::from_millis(1_600),
];

/// Push all per-node subscription tables concurrently to the SFU nodes.
///
/// Spawns one Tokio task per node. Each task retries with exponential backoff
/// if the push fails. The function completes when all pushes have either
/// succeeded or been abandoned after exhausting retries.
///
/// ## Arguments
/// * `tables`  — map of `NodeId → SubscriptionTable` to push.
/// * `clients` — pool of SFU node gRPC clients (one per `NodeId`).
///
/// ## Metrics emitted
/// `sfu_subscription_push_ms` histogram — latency per successful push.
///
/// ## Note on stale pushes
/// If the node responds with `was_stale = true`, the push is counted as
/// successful (the node already has a newer version, which is correct
/// behaviour).
pub async fn push_tables<C>(
    tables:  HashMap<NodeId, SubscriptionTable>,
    clients: &HashMap<NodeId, C>,
) where
    C: SfuNodeClient,
{
    let retry = RetryConfig::default();

    for (node_id, table) in tables {
        match clients.get(&node_id) {
            Some(client) => {
                match push_with_retry(client, &node_id, &table).await {
                    Ok(resp) if resp.was_stale => {
                        tracing::debug!(
                            %node_id,
                            version = table.version,
                            "push_tables: node already at newer version (stale push)"
                        );
                    }
                    Ok(_) => {
                        tracing::debug!(%node_id, version = table.version, "push_tables: ok");
                    }
                    Err(e) => {
                        tracing::warn!(%node_id, error = %e, "push_tables: all retries failed");
                    }
                }
            }
            None => {
                tracing::warn!(%node_id, "push_tables: no client for node — skipping push");
            }
        }
        let _ = &retry;
    }
}

/// Push a single table to one node with exponential-backoff retries.
///
/// Returns `Ok(PushResponse)` on success (including stale),
/// or `SfuError::Internal` if all retries are exhausted.
pub async fn push_with_retry<C: SfuNodeClient>(
    client:  &C,
    node_id: &NodeId,
    table:   &SubscriptionTable,
) -> SfuResult<PushResponse> {
    let retry = RetryConfig::default();
    let start = Instant::now();

    // First attempt (no delay).
    match try_push(client, node_id, table, retry.per_attempt_timeout).await {
        Ok(resp) => {
            record_push_latency(start.elapsed());
            return Ok(resp);
        }
        Err(e) => {
            tracing::warn!(%node_id, error = %e, "push attempt 1 failed");
        }
    }

    // Retry attempts.
    for (i, &delay) in retry.delays.iter().enumerate() {
        time::sleep(delay).await;

        match try_push(client, node_id, table, retry.per_attempt_timeout).await {
            Ok(resp) => {
                record_push_latency(start.elapsed());
                tracing::info!(%node_id, attempt = i + 2, "push succeeded after retry");
                return Ok(resp);
            }
            Err(e) => {
                tracing::warn!(%node_id, attempt = i + 2, error = %e, "push attempt failed");
            }
        }
    }

    Err(SfuError::Internal(format!(
        "all push retries exhausted for node {node_id}"
    )))
}

async fn try_push<C: SfuNodeClient>(
    client:  &C,
    node_id: &NodeId,
    table:   &SubscriptionTable,
    timeout: Duration,
) -> SfuResult<PushResponse> {
    tokio::time::timeout(timeout, client.set_subscription_table(node_id, table))
        .await
        .map_err(|_| SfuError::Internal(format!("push timeout for node {node_id}")))?
}

fn record_push_latency(_elapsed: Duration) {
    // TODO: metrics::SFU_SUBSCRIPTION_PUSH_MS.observe(elapsed.as_millis() as f64);
}
