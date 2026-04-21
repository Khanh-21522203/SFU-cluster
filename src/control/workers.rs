//! Background workers — periodic maintenance tasks for the control plane.
//!
//! | Worker            | Interval | Task                                       |
//! |-------------------|----------|--------------------------------------------|
//! | `heartbeat_sender`| 1 s      | Publish local `NodeCapacity` to gossip     |
//! | `session_gc`      | 5 min    | Destroy rooms idle > 30 min (via RM)       |
//! | `relay_audit`     | 60 s     | Subscribe to stale-stream events           |
//! | `gossip_gc`       | 10 s     | Expire stale gossip entries                |
//!
//! All workers are spawned as independent Tokio tasks. The `WorkerManager`
//! holds their `JoinHandle`s and aborts them on graceful shutdown (SIGTERM).
//!
//! See `docs/architecture.md § Background Workers`.

use crate::relay::{RelayManagerApi, RelayStreamEvent};
use crate::state::gossip::cache::GossipCache;
use crate::state::gossip::entry::GossipEntry;
use crate::types::*;

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::task::JoinHandle;
use tokio::time;

// ---------------------------------------------------------------------------
// WorkerManager
// ---------------------------------------------------------------------------

/// Owns all background worker task handles. Call `shutdown()` on SIGTERM.
pub struct WorkerManager {
    handles: Vec<JoinHandle<()>>,
}

impl WorkerManager {
    /// Spawn all background workers and return a manager that owns their handles.
    pub fn spawn_all(
        local_node_id: NodeId,
        relay_manager: Arc<dyn RelayManagerApi>,
        gossip_cache:  Arc<GossipCache>,
    ) -> Self {
        let mut handles = Vec::new();

        // 1. Heartbeat sender — 1 s
        handles.push(spawn_heartbeat_sender(
            local_node_id.clone(),
            Arc::clone(&gossip_cache),
        ));

        // 2. Relay stream audit — 60 s (event-driven, listens for stale events)
        handles.push(spawn_relay_audit(Arc::clone(&relay_manager)));

        // 3. Gossip GC — 10 s
        handles.push(spawn_gossip_gc(Arc::clone(&gossip_cache)));

        // Note: `session_gc` (idle room reaper) is implemented inside
        // `room_manager::lifecycle::RoomGcWorker`. It is spawned by the Room Manager
        // directly since it owns the topology tracker and state store references.
        // The 5-min interval and 30-min idle TTL are configured there.

        Self { handles }
    }

    /// Abort all background workers gracefully.
    ///
    /// Called from the SIGTERM handler so all tasks stop cleanly before
    /// the process exits.
    pub fn shutdown(self) {
        for handle in self.handles {
            handle.abort();
        }
        tracing::info!("WorkerManager: all background workers stopped");
    }
}

// ---------------------------------------------------------------------------
// Worker 1: Heartbeat sender
// ---------------------------------------------------------------------------
//
// Every 1 s, collect local node stats and publish them to the gossip cache
// under the key "node/capacity/{node_id}" with TTL = 5 s.
//
// The SWIM anti-entropy mechanism propagates the entry to all peers within
// ~1 probe interval so placement decisions everywhere use fresh capacity data.

fn spawn_heartbeat_sender(
    local_node_id: NodeId,
    gossip_cache:  Arc<GossipCache>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut ticker = time::interval(Duration::from_secs(1));
        ticker.set_missed_tick_behavior(time::MissedTickBehavior::Skip);

        loop {
            ticker.tick().await;

            let capacity = collect_local_capacity(&local_node_id);

            let key   = format!("node/capacity/{}", local_node_id);
            let value = match serde_json::to_vec(&capacity) {
                Ok(v)  => v,
                Err(e) => {
                    tracing::warn!(error = %e, "heartbeat_sender: serialize failed");
                    continue;
                }
            };

            let now_ms = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as i64;

            gossip_cache.upsert(GossipEntry::new(
                key,
                value,
                1,                       // version — incremented externally once a counter is wired
                now_ms,
                local_node_id.clone(),
                Duration::from_millis(5_000), // TTL = 5 s
            ));

            tracing::trace!(
                node_id = %local_node_id,
                cpu     = capacity.cpu_load_pct,
                streams = capacity.active_streams,
                "heartbeat_sender: capacity published"
            );
        }
    })
}

/// Collect the current node's capacity snapshot from system counters.
///
/// Reads CPU load from `/proc/loadavg` (1-min average / logical CPU count).
/// Active stream / bandwidth counters are wired once the RTP router exposes
/// `Arc<AtomicU64>` metrics handles. Until then they default to 0.
fn collect_local_capacity(node_id: &NodeId) -> NodeCapacity {
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64;

    NodeCapacity {
        node_id:               node_id.clone(),
        region:                String::new(),  // TODO: read from NodeRegistration
        data_center:           String::new(),  // TODO: read from NodeRegistration
        cpu_load_pct:          read_cpu_load_pct(),
        active_streams:        0,              // TODO: wire RtpRouter metric counter
        egress_bandwidth_gbps: 0.0,            // TODO: wire network interface stats
        active_rooms:          0,              // TODO: wire topology tracker counter
        active_peers:          0,              // TODO: wire topology tracker counter
        health:                NodeHealth::Alive,
        reported_at_unix_ms:   now_ms,
    }
}

/// Estimate CPU utilisation from `/proc/loadavg`.
///
/// Uses the 1-minute load average divided by the number of logical CPUs.
/// The result is clamped to [0.0, 100.0]. Returns 0.0 if the file cannot
/// be read (non-Linux or permission error — treated as "unknown load").
///
/// Note: load average is not the same as CPU utilisation, but it is a
/// reasonable proxy and requires no external crates.
fn read_cpu_load_pct() -> f32 {
    let content = match std::fs::read_to_string("/proc/loadavg") {
        Ok(c)  => c,
        Err(_) => return 0.0,
    };
    // Format: "0.52 0.58 0.59 1/512 12345"
    let load1: f32 = match content.split_whitespace().next().and_then(|s| s.parse().ok()) {
        Some(v) => v,
        None    => return 0.0,
    };
    let cpus = std::thread::available_parallelism()
        .map(|n| n.get() as f32)
        .unwrap_or(1.0);
    (load1 / cpus * 100.0).clamp(0.0, 100.0)
}

// ---------------------------------------------------------------------------
// Worker 2: Relay stream audit
// ---------------------------------------------------------------------------
//
// Subscribes to the relay manager's `RelayStreamEvent` broadcast and logs
// `StreamFailed` events. The primary GC mechanism is the SE's diff-based
// `reconcile_relay_streams` path. This worker handles events from the relay
// layer itself (e.g. QUIC connection loss) and feeds them into the control
// plane logs/metrics.
//
// A 60 s periodic log of relay event counts is also emitted as a liveness
// probe for the relay layer.

fn spawn_relay_audit(relay_manager: Arc<dyn RelayManagerApi>) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut rx = relay_manager.subscribe_stream_events();
        let mut periodic = time::interval(Duration::from_secs(60));
        periodic.tick().await; // skip immediate tick

        let mut failed_events: u32 = 0;
        let mut closed_events: u32 = 0;

        loop {
            tokio::select! {
                event = rx.recv() => {
                    match event {
                        Ok(RelayStreamEvent::StreamFailed { target_node, ssrc, reason }) => {
                            tracing::warn!(
                                %target_node,
                                ssrc,
                                %reason,
                                "relay_audit: stream failure event"
                            );
                            failed_events += 1;
                            // TODO: metrics::SFU_RELAY_STREAM_FAILURES_TOTAL.inc();
                        }
                        Ok(RelayStreamEvent::StreamClosed { target_node, ssrc }) => {
                            tracing::debug!(
                                %target_node,
                                ssrc,
                                "relay_audit: stream closed event"
                            );
                            closed_events += 1;
                        }
                        Ok(RelayStreamEvent::ConnectionLost { target_node }) => {
                            tracing::warn!(
                                %target_node,
                                "relay_audit: QUIC connection lost"
                            );
                            // TODO: metrics::SFU_RELAY_CONNECTION_LOSS_TOTAL.inc();
                        }
                        Ok(RelayStreamEvent::ConnectionRestored { target_node }) => {
                            tracing::info!(
                                %target_node,
                                "relay_audit: QUIC connection restored"
                            );
                        }
                        Ok(_) => {}
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                            tracing::warn!(
                                skipped = n,
                                "relay_audit: lagged behind relay events — some failure events may have been missed"
                            );
                            rx = relay_manager.subscribe_stream_events();
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                            tracing::error!("relay_audit: relay event channel closed — stopping");
                            return;
                        }
                    }
                }
                _ = periodic.tick() => {
                    tracing::info!(
                        failed = failed_events,
                        closed = closed_events,
                        "relay_audit: 60 s relay event summary"
                    );
                    failed_events = 0;
                    closed_events = 0;
                }
            }
        }
    })
}

// ---------------------------------------------------------------------------
// Worker 3: Gossip GC
// ---------------------------------------------------------------------------
//
// Every 10 s, call `gossip_cache.gc_expired()` to remove entries that have
// passed their TTL. Without this, the gossip cache grows unboundedly as new
// capacity entries are published every 1 s.

fn spawn_gossip_gc(gossip_cache: Arc<GossipCache>) -> JoinHandle<()> {
    const POLL_INTERVAL: Duration = Duration::from_secs(10);

    tokio::spawn(async move {
        let mut ticker = time::interval(POLL_INTERVAL);
        ticker.tick().await; // skip immediate tick

        loop {
            ticker.tick().await;

            let removed = gossip_cache.gc_expired();
            if removed > 0 {
                tracing::debug!(removed, "gossip_gc: expired entries removed");
                // TODO: metrics::SFU_GOSSIP_EXPIRED_TOTAL.add(removed as i64);
            }
        }
    })
}
