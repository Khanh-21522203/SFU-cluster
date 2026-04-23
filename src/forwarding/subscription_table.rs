//! SubscriptionTable — the atomic boundary between control plane and data plane.
//!
//! The control plane builds a new `SubscriptionTable` snapshot and installs it
//! via `SubscriptionTableHandle::swap()`. The forwarding hot path reads the
//! current snapshot via `SubscriptionTableHandle::load()` — lock-free,
//! zero-allocation.
//!
//! This is the RCU (Read-Copy-Update) pattern: readers never block writers,
//! and writers never block readers.
//!
//! See `docs/data-plane/forwarding.md § Subscription Table`.

use arc_swap::ArcSwap;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use crate::types::{NodeId, PeerId, TransportKey, LayerConfig};

/// Entry describing how to forward a packet to one subscriber.
#[derive(Debug, Clone)]
pub struct EgressEntry {
    /// The subscriber receiving this forwarded stream.
    pub subscriber_id:    PeerId,
    /// Index into the SRTP session pool for re-encryption.
    pub transport_key:    TransportKey,
    /// Maximum simulcast layer to forward.
    pub simulcast_config: LayerConfig,
    /// Bandwidth cap (0 = unlimited).
    pub max_bitrate_kbps: u32,
    /// If false, this subscription is soft-paused (no packets forwarded).
    pub active:           bool,
    /// Outgoing SSRC (rewritten from publisher's SSRC).
    pub ssrc_remap:       u32,
    /// ICE-negotiated UDP address for local subscribers.
    ///
    /// `None` for remote subscribers (use `relay_node` instead) or before ICE
    /// completes.
    ///
    /// Set by `SubscriptionTableHandle::update_peer_addr()` when the node-role
    /// `TransportEvent::PeerAddrResolved` fires.  Until then the router silently
    /// skips UDP egress for this entry (safe default \u2014 the peer has no active session).
    pub peer_addr:        Option<SocketAddr>,
    /// Node ID of the remote SFU if this subscriber is on a different node.
    ///
    /// When `Some(node)`, the forwarding engine routes via the relay egress
    /// sender instead of direct UDP.  `None` means the subscriber is local.
    pub relay_node:       Option<NodeId>,
}


/// Immutable snapshot of the subscription routing table.
///
/// Key: publisher SSRC as received on this node.
/// Value: list of subscribers that should receive this SSRC.
#[derive(Debug)]
pub struct SubscriptionTable {
    /// Monotonically increasing version. Used for conflict detection.
    pub version: u64,
    /// SSRC → egress routing list.
    pub entries: HashMap<u32, Vec<EgressEntry>>,
}

impl SubscriptionTable {
    /// Create an empty table (used at startup before first push).
    pub fn empty() -> Self {
        Self {
            version: 0,
            entries: HashMap::new(),
        }
    }

    /// Look up egress entries for a given publisher SSRC.
    ///
    /// Called on every RTP packet — O(1) hash lookup.
    #[inline]
    pub fn lookup(&self, ssrc: u32) -> &[EgressEntry] {
        self.entries.get(&ssrc).map(|v| v.as_slice()).unwrap_or(&[])
    }

    /// Number of unique SSRCs being routed.
    pub fn ssrc_count(&self) -> usize {
        self.entries.len()
    }

    /// Total number of egress entries across all SSRCs.
    pub fn total_egress_count(&self) -> usize {
        self.entries.values().map(|v| v.len()).sum()
    }
}

/// Thread-safe handle to the current SubscriptionTable.
///
/// # Usage
///
/// **Forwarding hot path** (readers): call `load()` to get an `Arc` guard.
/// This is an atomic load — no lock, no allocation, no CAS loop.
///
/// **Control plane** (writer): call `swap()` to install a new snapshot.
/// Old snapshot is dropped when the last reader releases it.
pub struct SubscriptionTableHandle {
    inner: ArcSwap<SubscriptionTable>,
}

impl SubscriptionTableHandle {
    pub fn new() -> Self {
        Self {
            inner: ArcSwap::new(Arc::new(SubscriptionTable::empty())),
        }
    }

    /// Atomic load of the current table snapshot.
    ///
    /// Returns a guard that derefs to `Arc<SubscriptionTable>`.
    /// The guard keeps the snapshot alive until dropped.
    #[inline]
    pub fn load(&self) -> arc_swap::Guard<Arc<SubscriptionTable>> {
        self.inner.load()
    }

    /// Atomically swap in a new table snapshot.
    ///
    /// Returns the previous snapshot (dropped when refcount reaches 0).
    pub fn swap(&self, new_table: SubscriptionTable) -> Arc<SubscriptionTable> {
        self.inner.swap(Arc::new(new_table))
    }

    /// Current table version.
    pub fn current_version(&self) -> u64 {
        self.inner.load().version
    }

    /// Update `peer_addr` for every `EgressEntry` whose `transport_key` matches.
    ///
    /// Called by the transport event handler when `TransportEvent::PeerAddrResolved`
    /// is received.  Atomically swaps in a new table snapshot with the updated address.
    pub fn update_peer_addr(&self, transport_key: TransportKey, peer_addr: SocketAddr) {
        let current  = self.inner.load();
        let mut entries = current.entries.clone();
        let mut updated = false;
        for egress_list in entries.values_mut() {
            for e in egress_list.iter_mut() {
                if e.transport_key == transport_key {
                    e.peer_addr = Some(peer_addr);
                    updated     = true;
                }
            }
        }
        if updated {
            self.inner.swap(Arc::new(SubscriptionTable {
                version: current.version + 1,
                entries,
            }));
            tracing::debug!(
                transport_key = transport_key.0,
                %peer_addr,
                "SubscriptionTable: peer_addr updated"
            );
        }
    }

    /// Patch the simulcast layer config for a single (subscriber, ssrc) pair.
    ///
    /// Called by the SfuNodeControl gRPC server when the control plane sends an
    /// `UpdateLayerConfig` RPC for immediate effect without a full table swap.
    /// Atomically installs a new snapshot with `version + 1`.
    pub fn update_layer_config(
        &self,
        subscriber_id: &crate::types::PeerId,
        ssrc:          u32,
        new_layer:     crate::types::LayerConfig,
    ) {
        let current = self.inner.load();
        let mut entries = current.entries.clone();
        let mut updated = false;

        if let Some(egress_list) = entries.get_mut(&ssrc) {
            for e in egress_list.iter_mut() {
                if &e.subscriber_id == subscriber_id {
                    e.simulcast_config = new_layer;
                    updated = true;
                }
            }
        }

        if updated {
            self.inner.swap(Arc::new(SubscriptionTable {
                version: current.version + 1,
                entries,
            }));
            tracing::debug!(
                %subscriber_id,
                ssrc,
                spatial  = new_layer.spatial,
                temporal = new_layer.temporal,
                "SubscriptionTable: layer config updated"
            );
        }
    }
}


impl Default for SubscriptionTableHandle {
    fn default() -> Self {
        Self::new()
    }
}
