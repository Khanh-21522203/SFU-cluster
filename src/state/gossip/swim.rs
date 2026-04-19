//! SWIM protocol implementation for failure detection and gossip dissemination.
//!
//! SWIM (Scalable Weakly-consistent Infection-style Process Group Membership)
//! provides O(log N) failure detection with bounded false positive rates.
//!
//! ## Protocol summary
//!
//! Every `probe_interval` (default: 1 s) each node:
//! 1. Picks a random member and sends a **Ping** carrying a unique `probe_id`.
//! 2. If no **Ack** within `probe_timeout` (500 ms), sends a **PingReq** to
//!    `k` random helpers with `requester_probe_id` so the relay Ack can be
//!    correlated without keying on `NodeId`.
//! 3. If still no Ack, marks the target **Suspect**.
//! 4. After `suspicion_timeout` (5 s) without a refutation, declares **Dead**
//!    and notifies the Node Health Monitor via a channel.
//!
//! ## Correctness properties
//!
//! - **ACK correlation**: `pending_acks` is keyed by `u64` probe_id, not
//!   `NodeId`. This eliminates the race described in §probe-collision: a direct
//!   probe and an indirect probe for the same target can run concurrently
//!   without overwriting each other's oneshot sender.
//! - **Oneshot result**: `timeout(rx).await` is checked via
//!   `matches!(..., Ok(Ok(())))` — an `Ok(Err(_))` (sender dropped without
//!   sending) is treated as probe failure, not success.
//!
//! See `docs/control-plane/state-store.md # SWIM Gossip`.

use crate::state::gossip::cache::GossipCache;
use crate::state::gossip::entry::GossipEntry;
use crate::types::NodeId;
use dashmap::DashMap;
use serde::{Serialize, Deserialize};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, RwLock};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::net::UdpSocket;
use tokio::sync::{mpsc, oneshot};
use tokio::time;

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

/// SWIM protocol configuration.
#[derive(Debug, Clone)]
pub struct SwimConfig {
    /// How often each node probes a random peer.
    pub probe_interval:    Duration,
    /// Timeout for a direct or relayed probe reply.
    pub probe_timeout:     Duration,
    /// Number of indirect probe delegates per failed direct probe.
    pub indirect_probes:   u32,
    /// How long a node remains Suspect before being declared Dead.
    pub suspicion_timeout: Duration,
    /// UDP address this node binds for SWIM protocol messages.
    pub bind_addr:         SocketAddr,
}

impl Default for SwimConfig {
    fn default() -> Self {
        Self {
            probe_interval:    Duration::from_secs(1),
            probe_timeout:     Duration::from_millis(500),
            indirect_probes:   3,
            suspicion_timeout: Duration::from_secs(5),
            bind_addr:         "127.0.0.1:7946"
                .parse()
                .expect("default SWIM bind addr is valid"),
        }
    }
}

// ---------------------------------------------------------------------------
// Member state machine
// ---------------------------------------------------------------------------

/// SWIM member health state.
#[derive(Debug, Clone)]
pub enum SwimMemberState {
    /// Node is responding to probes.
    Alive   { incarnation: u64 },
    /// Node missed a probe; waiting for `suspicion_timeout` before Dead.
    Suspect { incarnation: u64, since: Instant },
    /// Node declared Dead; awaiting cleanup.
    Dead,
}

/// A cluster peer tracked by the SWIM daemon.
#[derive(Debug, Clone)]
pub struct SwimMember {
    pub node_id: NodeId,
    pub addr:    SocketAddr,
    pub state:   SwimMemberState,
}

// ---------------------------------------------------------------------------
// Wire message format
// ---------------------------------------------------------------------------

/// Wire form of a `GossipEntry` — replaces the local-only `Instant expires_at`
/// with `u64 remaining_ttl_ms` so the entry can cross a process boundary.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GossipWire {
    pub key:                String,
    pub value:              Vec<u8>,
    pub version:            u64,
    pub updated_at_unix_ms: i64,
    pub origin:             NodeId,
    pub remaining_ttl_ms:   u64,
}

impl From<&GossipEntry> for GossipWire {
    fn from(e: &GossipEntry) -> Self {
        Self {
            key:                e.key.clone(),
            value:              e.value.clone(),
            version:            e.version,
            updated_at_unix_ms: e.updated_at_unix_ms,
            origin:             e.origin.clone(),
            remaining_ttl_ms:   e.remaining_ttl_ms(),
        }
    }
}

impl From<GossipWire> for GossipEntry {
    fn from(w: GossipWire) -> Self {
        GossipEntry::with_remaining_ttl_ms(
            w.key,
            w.value,
            w.version,
            w.updated_at_unix_ms,
            w.origin,
            w.remaining_ttl_ms,
        )
    }
}

/// SWIM protocol messages (JSON over UDP, max ~65 KB).
///
/// ## probe_id / requester_probe_id semantics
///
/// Every outgoing `Ping` carries a locally unique `probe_id` (monotonic u64).
/// The responder echoes it back in the `Ack.probe_id` so the prober can look
/// up `pending_acks[probe_id]` without keying on `NodeId`.
///
/// `PingReq` carries the requester's `requester_probe_id`; the relay echoes
/// it in the relay `Ack` sent back to the requester, enabling the requester
/// to find its own pending waiter without any `NodeId` lookup.
///
/// This design eliminates the "concurrent probe collision" bug that arose from
/// keying `pending_acks` by `NodeId`.
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type")]
enum SwimMessage {
    /// Direct probe: sender checks whether target is alive.
    Ping {
        from:        NodeId,
        /// Unique ID for this probe — echoed in the Ack so the prober can
        /// correlate without a NodeId lookup.
        probe_id:    u64,
        incarnation: u64,
        /// Gossip state piggybacked on probe messages.
        piggybacked: Vec<GossipWire>,
    },

    /// Indirect probe request: asks the recipient to relay a Ping to `target`.
    ///
    /// `requester_probe_id` is the probe ID the requester used to register its
    /// waiter in `pending_acks`. The relay must echo it in the relay `Ack`.
    PingReq {
        requester:           NodeId,
        target:              NodeId,
        target_addr:         SocketAddr,
        requester_probe_id:  u64,
    },

    /// Acknowledgement — closes a direct or relayed probe.
    ///
    /// `probe_id` must match the `probe_id` from the `Ping` (or the
    /// `requester_probe_id` from the `PingReq` for relay acks).
    Ack {
        from:        NodeId,
        for_node:    NodeId,
        /// Correlates to the corresponding `Ping.probe_id` or
        /// `PingReq.requester_probe_id`.
        probe_id:    u64,
        incarnation: u64,
        /// Gossip state piggybacked on ack messages.
        piggybacked: Vec<GossipWire>,
    },

    /// Anti-entropy full-state push to a random peer.
    Push {
        from:    NodeId,
        entries: Vec<GossipWire>,
    },
}

// ---------------------------------------------------------------------------
// SWIM daemon
// ---------------------------------------------------------------------------

/// SWIM protocol daemon.
///
/// ## Construction
///
/// ```ignore
/// let (daemon, death_rx) = SwimDaemon::new(node_id, config, gossip_cache).await?;
/// daemon.add_member(peer_id, peer_addr);
/// tokio::spawn(async move { daemon.run().await });
/// ```
///
/// ## Correctness
///
/// `pending_acks` is keyed by `u64` probe IDs (not `NodeId`), so concurrent
/// direct + indirect probes for the same target cannot overwrite each other's
/// waiter. All oneshot results are checked with `matches!(..., Ok(Ok(())))` so
/// a cancelled sender (Ok(Err(_))) is treated as probe failure.
#[derive(Clone)]
pub struct SwimDaemon {
    local_node_id: NodeId,
    config:        SwimConfig,
    /// All known cluster members and their current SWIM state.
    members:       Arc<RwLock<HashMap<NodeId, SwimMember>>>,
    /// Local gossip cache — entries piggybacked on outgoing SWIM messages.
    cache:         Arc<GossipCache>,
    /// Bound UDP socket shared across all clones via `Arc`.
    socket:        Arc<UdpSocket>,
    /// This node's SWIM incarnation number.
    incarnation:   Arc<AtomicU64>,
    /// Monotonic counter for unique probe IDs.
    ///
    /// Keyed as `pending_acks[probe_id]` rather than `pending_acks[NodeId]`.
    /// This means concurrent direct + indirect probes for the same target get
    /// distinct entries and cannot overwrite each other.
    next_probe_id: Arc<AtomicU64>,
    /// Pending probes: `probe_id -> oneshot::Sender<()>`.
    ///
    /// The sender is signalled when an `Ack` with the matching `probe_id`
    /// arrives. A cancelled sender (Ack never arrived, sender dropped on
    /// timeout path cleanup) is treated as probe failure.
    pending_acks:  Arc<DashMap<u64, oneshot::Sender<()>>>,
    /// Deaths are sent here; the NHM consumes the receiver side.
    death_tx:      mpsc::Sender<NodeId>,
}

impl SwimDaemon {
    /// Create a new SWIM daemon and bind the UDP socket.
    pub async fn new(
        local_node_id: NodeId,
        config:        SwimConfig,
        cache:         Arc<GossipCache>,
    ) -> std::io::Result<(Self, mpsc::Receiver<NodeId>)> {
        let socket = UdpSocket::bind(config.bind_addr).await?;
        let (death_tx, death_rx) = mpsc::channel(64);
        let daemon = Self {
            local_node_id,
            config,
            members:       Arc::new(RwLock::new(HashMap::new())),
            cache,
            socket:        Arc::new(socket),
            incarnation:   Arc::new(AtomicU64::new(1)),
            next_probe_id: Arc::new(AtomicU64::new(1)),
            pending_acks:  Arc::new(DashMap::new()),
            death_tx,
        };
        Ok((daemon, death_rx))
    }

    /// Register a known peer before `run()` is called.
    pub fn add_member(&self, node_id: NodeId, addr: SocketAddr) {
        let mut m = self.members.write().expect("swim members write lock");
        m.entry(node_id.clone()).or_insert(SwimMember {
            node_id,
            addr,
            state: SwimMemberState::Alive { incarnation: 0 },
        });
    }

    // -----------------------------------------------------------------------
    // Main event loop
    // -----------------------------------------------------------------------

    /// Run the SWIM protocol loop until the Tokio task is cancelled.
    pub async fn run(&self) {
        let mut probe_ticker     = time::interval(self.config.probe_interval);
        let mut suspicion_ticker = time::interval(Duration::from_secs(1));
        let mut anti_entropy_t   = time::interval(Duration::from_secs(10));

        probe_ticker.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
        suspicion_ticker.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
        anti_entropy_t.set_missed_tick_behavior(time::MissedTickBehavior::Skip);

        let mut buf = vec![0u8; 65_535];

        loop {
            tokio::select! {
                _ = probe_ticker.tick() => {
                    let d = self.clone();
                    tokio::spawn(async move { d.tick_probe().await });
                }
                _ = suspicion_ticker.tick() => {
                    self.tick_suspicion_reaper().await;
                }
                _ = anti_entropy_t.tick() => {
                    let d = self.clone();
                    tokio::spawn(async move { d.tick_anti_entropy().await });
                }
                res = self.socket.recv_from(&mut buf) => {
                    match res {
                        Ok((len, peer_addr)) => {
                            let data = buf[..len].to_vec();
                            let d = self.clone();
                            tokio::spawn(async move {
                                d.handle_incoming(&data, peer_addr).await;
                            });
                        }
                        Err(e) => {
                            tracing::warn!(error = %e, "SWIM: recv_from error");
                        }
                    }
                }
            }
        }
    }

    // -----------------------------------------------------------------------
    // Probe cycle
    // -----------------------------------------------------------------------

    async fn tick_probe(&self) {
        let target = match self.pick_random_member(&[]) {
            Some(t) => t,
            None    => return,
        };

        // Step 1: Direct probe.
        if self.direct_probe(&target).await {
            return;
        }

        // Step 2: Indirect probe via k random helpers.
        //
        // Allocate a fresh probe_id for the indirect probe so it can run
        // concurrently with any previous direct probe for the same target
        // without overwriting pending_acks.
        let indirect_id = self.next_probe_id.fetch_add(1, Ordering::SeqCst);
        let (tx, rx) = oneshot::channel::<()>();
        self.pending_acks.insert(indirect_id, tx);

        let helpers = self.pick_n_random_members(
            self.config.indirect_probes as usize,
            &[target.node_id.clone()],
        );
        for helper in &helpers {
            let msg = SwimMessage::PingReq {
                requester:          self.local_node_id.clone(),
                target:             target.node_id.clone(),
                target_addr:        target.addr,
                requester_probe_id: indirect_id,
            };
            if let Err(e) = self.send_msg(&msg, helper.addr).await {
                tracing::warn!(
                    helper  = %helper.node_id.0,
                    target  = %target.node_id.0,
                    error   = %e,
                    "SWIM: PingReq send failed"
                );
            }
        }

        // Wait for any helper to relay an Ack carrying our indirect_id.
        //
        // FIX #1: use matches!(..., Ok(Ok(()))) to distinguish:
        //   Ok(Ok(())) — Ack received in time                 → liveness confirmed
        //   Ok(Err(_)) — sender dropped (internal logic bug)  → treat as failure
        //   Err(_)     — timeout expired                      → treat as failure
        let got_indirect_ack = matches!(
            time::timeout(self.config.probe_timeout, rx).await,
            Ok(Ok(()))
        );
        // Remove stale entry if timeout fired first.
        self.pending_acks.remove(&indirect_id);

        if !got_indirect_ack {
            self.mark_suspect(&target.node_id);
        }
    }

    /// Send a direct Ping and wait up to `probe_timeout` for the Ack.
    ///
    /// Returns `true` if the probe succeeded (Ack received, channel not cancelled).
    async fn direct_probe(&self, target: &SwimMember) -> bool {
        // Allocate a unique probe_id for this probe.
        let probe_id = self.next_probe_id.fetch_add(1, Ordering::SeqCst);
        let my_inc = self.incarnation.load(Ordering::SeqCst);
        let msg = SwimMessage::Ping {
            from:        self.local_node_id.clone(),
            probe_id,
            incarnation: my_inc,
            piggybacked: self.collect_piggybacked(8),
        };
        if let Err(e) = self.send_msg(&msg, target.addr).await {
            tracing::warn!(
                target = %target.node_id.0, error = %e, "SWIM: Ping send failed"
            );
            return false;
        }

        let (tx, rx) = oneshot::channel::<()>();
        self.pending_acks.insert(probe_id, tx);

        // FIX #1: require Ok(Ok(())) — Ok(Err(_)) from a cancelled sender
        // must be treated as probe failure, not success.
        let ok = matches!(
            time::timeout(self.config.probe_timeout, rx).await,
            Ok(Ok(()))
        );
        self.pending_acks.remove(&probe_id);
        ok
    }

    // -----------------------------------------------------------------------
    // Suspicion reaper
    // -----------------------------------------------------------------------

    async fn tick_suspicion_reaper(&self) {
        let to_dead: Vec<NodeId> = {
            let members = self.members.read().expect("swim members read lock");
            members.values()
                .filter_map(|m| {
                    if let SwimMemberState::Suspect { since, .. } = m.state {
                        if since.elapsed() >= self.config.suspicion_timeout {
                            return Some(m.node_id.clone());
                        }
                    }
                    None
                })
                .collect()
        };
        for id in to_dead {
            self.declare_dead(&id).await;
        }
    }

    async fn declare_dead(&self, node_id: &NodeId) {
        {
            let mut m = self.members.write().expect("swim members write lock");
            if let Some(member) = m.get_mut(node_id) {
                member.state = SwimMemberState::Dead;
            }
        }
        tracing::warn!(node_id = %node_id.0, "SWIM: node declared Dead");
        let _ = self.death_tx.send(node_id.clone()).await;
    }

    // -----------------------------------------------------------------------
    // Anti-entropy
    // -----------------------------------------------------------------------

    async fn tick_anti_entropy(&self) {
        let peer = match self.pick_random_member(&[]) {
            Some(p) => p,
            None    => return,
        };
        let entries = self.collect_piggybacked(128);
        let msg = SwimMessage::Push {
            from:    self.local_node_id.clone(),
            entries,
        };
        if let Err(e) = self.send_msg(&msg, peer.addr).await {
            tracing::warn!(
                peer = %peer.node_id.0, error = %e, "SWIM: anti-entropy Push failed"
            );
        }
    }

    // -----------------------------------------------------------------------
    // Incoming message handler
    // -----------------------------------------------------------------------

    async fn handle_incoming(&self, data: &[u8], _peer_addr: SocketAddr) {
        let msg: SwimMessage = match serde_json::from_slice(data) {
            Ok(m)  => m,
            Err(e) => {
                tracing::warn!(error = %e, "SWIM: failed to parse message; ignoring");
                return;
            }
        };
        match msg {
            SwimMessage::Ping { from, probe_id, incarnation, piggybacked } => {
                self.apply_piggybacked(&piggybacked);
                self.mark_alive(&from, incarnation);

                let my_inc = self.incarnation.load(Ordering::SeqCst);
                // Echo probe_id back so the prober can look up pending_acks[probe_id].
                // for_node = self.local_node_id: "I am alive".
                let ack = SwimMessage::Ack {
                    from:        self.local_node_id.clone(),
                    for_node:    self.local_node_id.clone(),
                    probe_id,
                    incarnation: my_inc,
                    piggybacked: self.collect_piggybacked(8),
                };
                if let Some(addr) = self.member_addr(&from) {
                    if let Err(e) = self.send_msg(&ack, addr).await {
                        tracing::warn!(
                            target = %from.0, error = %e, "SWIM: Ack send failed"
                        );
                    }
                }
            }

            SwimMessage::PingReq { requester, target, target_addr, requester_probe_id } => {
                let d = self.clone();
                tokio::spawn(async move {
                    d.relay_ping_req(requester, target, target_addr, requester_probe_id).await;
                });
            }

            SwimMessage::Ack { from, for_node: _, probe_id, incarnation, piggybacked } => {
                self.apply_piggybacked(&piggybacked);
                self.mark_alive(&from, incarnation);
                // Unblock whichever probe task is waiting for this probe_id.
                // probe_id keys are unique per probe and no longer collide on NodeId.
                if let Some((_, tx)) = self.pending_acks.remove(&probe_id) {
                    let _ = tx.send(());
                }
            }

            SwimMessage::Push { from: _, entries } => {
                self.apply_piggybacked(&entries);
            }
        }
    }

    /// Forward a `PingReq` to `target`, await its Ack, and relay back to requester.
    ///
    /// Uses a separate local `probe_id` for the helper→target Ping.
    /// When the target Acks, the helper sends a relay Ack to the requester
    /// carrying `requester_probe_id` so the requester's `pending_acks` lookup
    /// succeeds without any NodeId collision.
    async fn relay_ping_req(
        &self,
        requester:          NodeId,
        target:             NodeId,
        target_addr:        SocketAddr,
        requester_probe_id: u64,
    ) {
        // Allocate our own probe_id for the helper→target Ping.
        let helper_probe_id = self.next_probe_id.fetch_add(1, Ordering::SeqCst);
        let my_inc = self.incarnation.load(Ordering::SeqCst);
        let ping = SwimMessage::Ping {
            from:        self.local_node_id.clone(),
            probe_id:    helper_probe_id,
            incarnation: my_inc,
            piggybacked: vec![],
        };
        if let Err(e) = self.send_msg(&ping, target_addr).await {
            tracing::warn!(
                target = %target.0, error = %e, "SWIM: relay Ping send failed"
            );
            return;
        }

        // Wait for the target's Ack of helper_probe_id.
        let (tx, rx) = oneshot::channel::<()>();
        self.pending_acks.insert(helper_probe_id, tx);

        // FIX #1: Ok(Err(_)) from a cancelled sender = failure.
        let got_ack = matches!(
            time::timeout(self.config.probe_timeout, rx).await,
            Ok(Ok(()))
        );
        self.pending_acks.remove(&helper_probe_id);

        if got_ack {
            let my_inc2 = self.incarnation.load(Ordering::SeqCst);
            // FIX #2: relay Ack carries requester_probe_id, not helper_probe_id,
            // so the requester's pending_acks lookup finds the right waiter.
            let ack = SwimMessage::Ack {
                from:        self.local_node_id.clone(),
                for_node:    target.clone(),
                probe_id:    requester_probe_id,
                incarnation: my_inc2,
                piggybacked: vec![],
            };
            if let Some(req_addr) = self.member_addr(&requester) {
                if let Err(e) = self.send_msg(&ack, req_addr).await {
                    tracing::warn!(
                        requester = %requester.0, error = %e,
                        "SWIM: relay Ack-to-requester send failed"
                    );
                }
            }
        }
    }

    // -----------------------------------------------------------------------
    // Member state transitions
    // -----------------------------------------------------------------------

    fn mark_alive(&self, node_id: &NodeId, incarnation: u64) {
        if node_id == &self.local_node_id { return; }
        let mut m = self.members.write().expect("swim members write lock");
        let Some(member) = m.get_mut(node_id) else { return };
        match member.state {
            SwimMemberState::Alive { incarnation: old } if old >= incarnation => {}
            SwimMemberState::Dead => {}
            _ => {
                member.state = SwimMemberState::Alive { incarnation };
                tracing::debug!(node_id = %node_id.0, incarnation, "SWIM: node Alive");
            }
        }
    }

    fn mark_suspect(&self, node_id: &NodeId) {
        let mut m = self.members.write().expect("swim members write lock");
        let Some(member) = m.get_mut(node_id) else { return };
        if let SwimMemberState::Alive { incarnation } = member.state {
            member.state = SwimMemberState::Suspect {
                incarnation,
                since: Instant::now(),
            };
            tracing::warn!(node_id = %node_id.0, "SWIM: node marked Suspect");
        }
    }

    fn member_addr(&self, node_id: &NodeId) -> Option<SocketAddr> {
        self.members
            .read()
            .expect("swim members read lock")
            .get(node_id)
            .map(|m| m.addr)
    }

    // -----------------------------------------------------------------------
    // Random member selection (unchanged)
    // -----------------------------------------------------------------------

    fn pick_random_member(&self, exclude: &[NodeId]) -> Option<SwimMember> {
        let m = self.members.read().expect("swim members read lock");
        let candidates: Vec<&SwimMember> = m.values()
            .filter(|m| !matches!(m.state, SwimMemberState::Dead))
            .filter(|m| m.node_id != self.local_node_id)
            .filter(|m| !exclude.contains(&m.node_id))
            .collect();
        if candidates.is_empty() { return None; }
        Some(candidates[pseudo_rand(candidates.len())].clone())
    }

    fn pick_n_random_members(&self, n: usize, exclude: &[NodeId]) -> Vec<SwimMember> {
        let m = self.members.read().expect("swim members read lock");
        let mut candidates: Vec<SwimMember> = m.values()
            .filter(|m| !matches!(m.state, SwimMemberState::Dead))
            .filter(|m| m.node_id != self.local_node_id)
            .filter(|m| !exclude.contains(&m.node_id))
            .cloned()
            .collect();
        let take = n.min(candidates.len());
        for i in 0..take {
            let j = i + pseudo_rand(candidates.len() - i);
            candidates.swap(i, j);
        }
        candidates.into_iter().take(take).collect()
    }

    // -----------------------------------------------------------------------
    // Gossip piggyback helpers (unchanged)
    // -----------------------------------------------------------------------

    fn collect_piggybacked(&self, max: usize) -> Vec<GossipWire> {
        let mut wires: Vec<GossipWire> = self.cache.entries_snapshot()
            .iter()
            .map(GossipWire::from)
            .collect();
        wires.sort_by(|a, b| b.remaining_ttl_ms.cmp(&a.remaining_ttl_ms));
        wires.into_iter().take(max).collect()
    }

    fn apply_piggybacked(&self, wires: &[GossipWire]) {
        for w in wires {
            self.cache.upsert(GossipEntry::from(w.clone()));
        }
    }

    // -----------------------------------------------------------------------
    // UDP transport (unchanged)
    // -----------------------------------------------------------------------

    async fn send_msg(&self, msg: &SwimMessage, addr: SocketAddr) -> std::io::Result<()> {
        let bytes = serde_json::to_vec(msg).map_err(|e| {
            std::io::Error::new(std::io::ErrorKind::InvalidData, e.to_string())
        })?;
        self.socket.send_to(&bytes, addr).await.map(|_| ())
    }
}

// ---------------------------------------------------------------------------
// Pseudo-random helper (unchanged)
// ---------------------------------------------------------------------------

fn pseudo_rand(n: usize) -> usize {
    if n <= 1 { return 0; }
    use std::time::{SystemTime, UNIX_EPOCH};
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .subsec_nanos() as usize;
    nanos.wrapping_mul(2_654_435_761).wrapping_add(1) % n
}
