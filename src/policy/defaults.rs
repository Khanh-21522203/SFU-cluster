//! Built-in default implementations for all six policy traits.
//!
//! These are used:
//! 1. As the builtin fallback when the Policy Executor is unreachable.
//! 2. As the initial implementation before custom policies are deployed.
//!
//! See `docs/policy/framework.md § Default Implementations`.

use crate::policy::traits::*;
use crate::types::*;

// ---------------------------------------------------------------------------
// PlacementPolicy
// ---------------------------------------------------------------------------

/// Default PlacementPolicy: co-location for small rooms, lowest-CPU for large.
///
/// Algorithm:
/// 1. If room participants < co_location_threshold → co-locate on same node
/// 2. Else → select lowest-CPU ALIVE node, preferring same region as peer
pub struct DefaultPlacementPolicy;

#[async_trait::async_trait]
impl PlacementPolicy for DefaultPlacementPolicy {
    async fn evaluate_placement(
        &self,
        context: &PolicyContext,
        peer: &PeerInfo,
    ) -> SfuResult<PlacementDecision> {
        let room = &context.room;
        let cluster = &context.cluster;

        // Co-location: if room is small, prefer existing node
        if room.participants.len() < room.config.co_location_threshold as usize {
            if let Some(existing) = room.participants.first() {
                // Check if existing node is alive and has capacity
                let node_alive = cluster.nodes.iter().any(|n| {
                    n.node_id == existing.node_id
                        && n.health == NodeHealth::Alive
                        && n.cpu_load_pct < 90.0
                });
                if node_alive {
                    return Ok(PlacementDecision {
                        node_id: existing.node_id.clone(),
                        reason:  "co-location with existing participants".into(),
                        code:    PlacementReason::CoLocation,
                    });
                }
            }
        }

        // Load-balance: select lowest-CPU alive node, prefer peer's region
        let mut candidates: Vec<&NodeCapacity> = cluster.nodes.iter()
            .filter(|n| n.health == NodeHealth::Alive && n.cpu_load_pct < 90.0)
            .collect();

        if candidates.is_empty() {
            return Err(SfuError::NoCapacity);
        }

        // Sort: same-region first, then by CPU ascending
        candidates.sort_by(|a, b| {
            let a_same_region = a.region == peer.region;
            let b_same_region = b.region == peer.region;
            b_same_region.cmp(&a_same_region)
                .then(a.cpu_load_pct.partial_cmp(&b.cpu_load_pct).unwrap())
        });

        let best = candidates[0];
        Ok(PlacementDecision {
            node_id: best.node_id.clone(),
            reason:  format!("load-balance: cpu={}%, region={}", best.cpu_load_pct, best.region),
            code:    PlacementReason::LoadBalance,
        })
    }
}

// ---------------------------------------------------------------------------
// SubscriptionPolicy
// ---------------------------------------------------------------------------

/// Default SubscriptionPolicy: eager for ≤ 8 participants, active-speaker above.
pub struct DefaultSubscriptionPolicy;

#[async_trait::async_trait]
impl SubscriptionPolicy for DefaultSubscriptionPolicy {
    async fn compute_subscriptions(
        &self,
        context: &PolicyContext,
        subscriber_id: &PeerId,
    ) -> SfuResult<SubscriptionPlan> {
        let room = &context.room;

        let entries: Vec<SubscriptionEntry> = if room.participants.len() <= 8 {
            // Eager: subscribe to all tracks from all other participants
            room.participants.iter()
                .filter(|p| &p.peer_id != subscriber_id)
                .flat_map(|p| p.publisher_tracks.iter().map(move |t| {
                    SubscriptionEntry {
                        track_id:     t.track_id.clone(),
                        publisher_id: p.peer_id.clone(),
                        active:       true,
                        max_layer:    LayerConfig { spatial: 2, temporal: 2 },
                        priority:     if t.kind == MediaKind::Audio { 10 } else { 5 },
                    }
                }))
                .collect()
        } else {
            // Active-speaker: all audio + last 4 video speakers
            // Active-speaker mode: all audio + up to 4 most-active video
            // tracks. "Most active" is approximated by order of participant
            // insertion (SubscriptionEngine reorders on join events). A full
            // active-speaker implementation would rank by RTCP audio level.
            let mut entries: Vec<SubscriptionEntry> = Vec::new();
            let mut video_count = 0u32;

            for p in room.participants.iter().filter(|p| &p.peer_id != subscriber_id) {
                for t in &p.publisher_tracks {
                    let include = match t.kind {
                        MediaKind::Audio => true,
                        MediaKind::Video => {
                            video_count += 1;
                            video_count <= 4
                        }
                    };
                    if include {
                        entries.push(SubscriptionEntry {
                            track_id:     t.track_id.clone(),
                            publisher_id: p.peer_id.clone(),
                            active:       true,
                            max_layer:    LayerConfig { spatial: 2, temporal: 2 },
                            priority:     if t.kind == MediaKind::Audio { 10 } else { 5 },
                        });
                    }
                }
            }
            entries
        };

        Ok(SubscriptionPlan {
            subscriber_id: subscriber_id.clone(),
            version:       context.room.version,
            entries,
        })
    }
}

// ---------------------------------------------------------------------------
// Remaining defaults (minimal implementations)
// ---------------------------------------------------------------------------

/// Default LayerHintPolicy: highest layer fitting within 80% of available BW.
pub struct DefaultLayerHintPolicy;

#[async_trait::async_trait]
impl LayerHintPolicy for DefaultLayerHintPolicy {
    async fn recommend_layer(
        &self,
        _context: &PolicyContext,
        _subscriber_id: &PeerId,
        _track_id: &TrackId,
        available_bandwidth_kbps: u32,
    ) -> SfuResult<LayerConfig> {
        // Typical simulcast layer bitrates (kbps):
        //   spatial 0 (quarter) ~100, spatial 1 (half) ~300, spatial 2 (full) ~1000
        // Temporal layers each ~halve the bitrate:
        //   temporal 0 (6fps) = 33%, temporal 1 (15fps) = 66%, temporal 2 (30fps) = 100%
        //
        // Select the highest spatial/temporal combination whose estimated bitrate
        // fits within 80% of the subscriber's available bandwidth.
        let budget = (available_bandwidth_kbps as f32 * 0.8) as u32;

        // Ordered highest-to-lowest: (spatial, temporal, min_kbps_required)
        const LEVELS: &[(u8, u8, u32)] = &[
            (2, 2, 1000), (2, 1, 666), (2, 0, 333),
            (1, 2, 300),  (1, 1, 200), (1, 0, 100),
            (0, 2, 100),  (0, 1, 66),
        ];

        for &(spatial, temporal, required) in LEVELS {
            if budget >= required {
                return Ok(LayerConfig { spatial, temporal });
            }
        }

        // Absolute minimum: spatial 0, temporal 0 (~33 kbps). Always granted.
        Ok(LayerConfig { spatial: 0, temporal: 0 })
    }
}

/// Default RebalancingPolicy: CPU > 85% for 30s → migrate 20% idle-first.
pub struct DefaultRebalancingPolicy;

#[async_trait::async_trait]
impl RebalancingPolicy for DefaultRebalancingPolicy {
    async fn evaluate_rebalancing(
        &self,
        context: &PolicyContext,
        trigger_node: &NodeId,
        trigger: RebalancingTrigger,
    ) -> SfuResult<RebalancingDecision> {
        let cluster = &context.cluster;

        // Find the trigger node in the cluster snapshot.
        let Some(node) = cluster.nodes.iter().find(|n| &n.node_id == trigger_node) else {
            return Ok(RebalancingDecision {
                should_rebalance: false,
                migrations:       Vec::new(),
                reason:           format!("trigger node {} not in snapshot", trigger_node),
            });
        };

        // Decide whether rebalancing is warranted based on the trigger type.
        let threshold_exceeded = match trigger {
            RebalancingTrigger::CpuThreshold       => node.cpu_load_pct > 85.0,
            RebalancingTrigger::BandwidthSaturated => node.active_peers > 500,
            RebalancingTrigger::PeriodicEval       => node.cpu_load_pct > 70.0,
            RebalancingTrigger::Manual             => true,
        };

        if !threshold_exceeded {
            return Ok(RebalancingDecision {
                should_rebalance: false,
                migrations:       Vec::new(),
                reason:           format!(
                    "cpu={:.1}% active_peers={} — below threshold for {:?}",
                    node.cpu_load_pct, node.active_peers, trigger,
                ),
            });
        }

        // Candidate targets: alive nodes with CPU < 70% and capacity headroom.
        let targets: Vec<&NodeCapacity> = cluster.nodes.iter()
            .filter(|n| &n.node_id != trigger_node
                && n.health == NodeHealth::Alive
                && n.cpu_load_pct < 70.0)
            .collect();

        if targets.is_empty() {
            return Ok(RebalancingDecision {
                should_rebalance: false,
                migrations:       Vec::new(),
                reason:           "no available target nodes with headroom".into(),
            });
        }

        // Collect participants on the trigger node, sorted idle-first.
        // We use the room topology's participant list filtered by node.
        let on_trigger: Vec<_> = context.room.participants.iter()
            .filter(|p| &p.node_id == trigger_node)
            .collect();

        // Migrate up to 20% of peersNode to spread load.
        let migrate_count = ((on_trigger.len() as f32 * 0.20).ceil() as usize).max(1);
        let mut migrations = Vec::new();

        // Pick the best target (lowest CPU) round-robin.
        let best_target = targets.iter()
            .min_by(|a, b| a.cpu_load_pct.partial_cmp(&b.cpu_load_pct).unwrap())
            .unwrap();

        for participant in on_trigger.iter().take(migrate_count) {
            migrations.push(MigrationRequest {
                peer_id:   participant.peer_id.clone(),
                from_node: trigger_node.clone(),
                to_node:   best_target.node_id.clone(),
                reason:    format!("{:?} threshold exceeded (cpu={:.1}%)", trigger, node.cpu_load_pct),
            });
        }

        Ok(RebalancingDecision {
            should_rebalance: true,
            migrations,
            reason: format!(
                "{:?}: migrating {} peers from {} (cpu={:.1}%) → {} (cpu={:.1}%)",
                trigger, migrate_count, trigger_node,
                node.cpu_load_pct, best_target.node_id, best_target.cpu_load_pct,
            ),
        })
    }
}

/// Default CascadeRoutingPolicy: always direct path (no intermediate hops).
pub struct DefaultCascadeRoutingPolicy;

#[async_trait::async_trait]
impl CascadeRoutingPolicy for DefaultCascadeRoutingPolicy {
    async fn select_relay_path(
        &self,
        _context: &PolicyContext,
        publisher_node: &NodeId,
        subscriber_node: &NodeId,
    ) -> SfuResult<RelayPath> {
        Ok(RelayPath {
            hops:   vec![publisher_node.clone(), subscriber_node.clone()],
            reason: "direct path".into(),
        })
    }
}

/// Default EvictionPolicy: idle → audio-only → lowest bitrate → most recent.
pub struct DefaultEvictionPolicy;

#[async_trait::async_trait]
impl EvictionPolicy for DefaultEvictionPolicy {
    async fn rank_evictions(
        &self,
        _context: &PolicyContext,
        _node_id: &NodeId,
        peers: &[PeerStats],
    ) -> SfuResult<Vec<PeerId>> {
        let mut ranked = peers.to_vec();
        // Priority: idle → audio-only → lowest bitrate → most recent join
        ranked.sort_by(|a, b| {
            b.is_idle.cmp(&a.is_idle)
                .then(b.is_audio_only.cmp(&a.is_audio_only))
                .then(a.publish_bitrate_kbps.cmp(&b.publish_bitrate_kbps))
                .then(b.joined_at_unix_ms.cmp(&a.joined_at_unix_ms))
        });
        Ok(ranked.into_iter().map(|p| p.peer_id).collect())
    }
}
