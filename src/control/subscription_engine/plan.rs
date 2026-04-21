//! Plan aggregation — builds per-node `SubscriptionTable`s from plans.
//!
//! After computing subscription plans for all affected subscribers, the
//! Subscription Engine aggregates them into one `SubscriptionTable` per SFU
//! node and pushes each table to its respective node.
//!
//! ## SubscriptionTable key space
//!
//! The table key is the publisher SSRC **as it arrives on this node**:
//! - Local publisher → their actual SSRC.
//! - Remote publisher (relay ingress) → same SSRC value (no rewrite at the
//!   relay layer).
//!
//! See `docs/control-plane/subscription-engine.md § Computing the
//! SubscriptionTable from Plans`.

use crate::forwarding::subscription_table::{EgressEntry, SubscriptionTable};
use crate::types::*;
use std::collections::HashMap;

// ---------------------------------------------------------------------------
// Aggregation
// ---------------------------------------------------------------------------

/// Aggregate subscription plans across all subscribers into one
/// `SubscriptionTable` per SFU node.
///
/// ## Arguments
///
/// * `plans`            — all subscriber plans for the room (full set).
/// * `topology`         — current room topology (used for node lookup).
/// * `topology_version` — Raft version of the topology (used as table version).
///
/// ## Returns
///
/// `HashMap<NodeId, SubscriptionTable>` — one table per node that hosts at
/// least one subscriber in this room.
pub fn aggregate_to_tables(
    plans:            &[SubscriptionPlan],
    topology:         &RoomTopology,
    topology_version: u64,
) -> HashMap<NodeId, SubscriptionTable> {
    // subscriber_id → node_id
    let subscriber_nodes: HashMap<&PeerId, &NodeId> = topology
        .participants
        .iter()
        .map(|(pid, ps)| (pid, &ps.node))
        .collect();

    // publisher_id → Vec<TrackInfo>
    let publisher_tracks: HashMap<&PeerId, &[TrackInfo]> = topology
        .participants
        .iter()
        .map(|(pid, ps)| (pid, ps.publisher_tracks.as_slice()))
        .collect();

    // Per-node accumulator: NodeId → { ssrc → Vec<EgressEntry> }
    let mut node_tables: HashMap<NodeId, HashMap<u32, Vec<EgressEntry>>> = HashMap::new();

    for plan in plans {
        // Determine which node this subscriber is on.
        let sub_node = match subscriber_nodes.get(&plan.subscriber_id) {
            Some(n) => (*n).clone(),
            None => {
                tracing::warn!(
                    subscriber_id = %plan.subscriber_id,
                    "aggregate_to_tables: subscriber not found in topology — skipping"
                );
                continue;
            }
        };

        let ssrc_map = node_tables.entry(sub_node.clone()).or_default();

        for entry in &plan.entries {
            if !entry.active {
                continue;
            }

            // Find the publisher's SSRC for this track.
            let ssrc = match publisher_tracks.get(&entry.publisher_id) {
                Some(tracks) => tracks
                    .iter()
                    .find(|t| t.track_id == entry.track_id)
                    .map(|t| t.ssrc),
                None => None,
            };

            let ssrc = match ssrc {
                Some(s) => s,
                None => {
                    tracing::debug!(
                        publisher_id = %entry.publisher_id,
                        track_id = %entry.track_id,
                        "aggregate_to_tables: SSRC not found for track — skipping entry"
                    );
                    continue;
                }
            };

            // Build the EgressEntry for this subscriber.
            let egress = EgressEntry {
                subscriber_id:    plan.subscriber_id.clone(),
                transport_key:    TransportKey(0), // TODO: resolve from SFU node session pool
                simulcast_config: entry.max_layer,
                max_bitrate_kbps: 0,               // TODO: derive from LayerConfig
                active:           entry.active,
                ssrc_remap:       ssrc,             // SSRC rewriting handled by SFU node
                // TODO(dtls): populated by the ICE/DTLS task once transport is established.
                peer_addr:        None,
                // TODO(relay): set to Some(target_node) when subscriber is on a remote node.
                relay_node:       None,
            };

            ssrc_map.entry(ssrc).or_default().push(egress);
        }
    }

    // Convert HashMap<u32, Vec<EgressEntry>> → SubscriptionTable per node.
    node_tables
        .into_iter()
        .map(|(node_id, entries)| {
            (
                node_id,
                SubscriptionTable {
                    version: topology_version,
                    entries,
                },
            )
        })
        .collect()
}

// ---------------------------------------------------------------------------
// Merge (incremental update)
// ---------------------------------------------------------------------------

/// Merge a layer-config-only update into an existing `SubscriptionTable`.
///
/// Builds a new `SubscriptionTable` (immutable snapshot) with only the
/// changed `EgressEntry` updated, incrementing the version by 1.
///
/// This avoids a full table rebuild for `update_layer_hint` calls.
pub fn merge_layer_update(
    current:       &SubscriptionTable,
    subscriber_id: &PeerId,
    ssrc:          u32,
    new_layer:     LayerConfig,
) -> SubscriptionTable {
    let mut new_entries = current.entries.clone();

    if let Some(egress_list) = new_entries.get_mut(&ssrc) {
        for entry in egress_list.iter_mut() {
            if &entry.subscriber_id == subscriber_id {
                entry.simulcast_config = new_layer;
            }
        }
    }

    SubscriptionTable {
        version: current.version + 1,
        entries: new_entries,
    }
}
