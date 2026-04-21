//! Cluster State Store -- two-tier state management.
//!
//! **Strong tier (Raft):** Linearizable writes for placement state, node
//! registration, and failure records. Uses `openraft`.
//!
//! **Hot tier (Gossip):** Eventually consistent reads for topology snapshots,
//! node capacity, and relay graphs. Uses SWIM protocol.
//!
//! ## Usage
//!
//! The main entry point for production code is [`init()`], which constructs
//! and wires both tiers and returns an `Arc<dyn ClusterStateStore>`.
//!
//! See `docs/control-plane/state-store.md` for full specification.

pub mod raft;
pub mod gossip;
pub mod store_impl;

use crate::types::*;
use crate::state::raft::commands::{RaftCommand, RaftResponse};
use crate::state::raft::store::{RaftCommitEvent, RoomPlacement};
use crate::state::gossip::entry::GossipEntry;
use tokio::sync::broadcast;

/// Unified API for the two-tier cluster state store.
///
/// Consumed by the control plane modules (Room Manager, Subscription Engine,
/// Node Health Monitor).  The data plane does **not** import this trait.
///
/// ## Linearizability contract
///
/// - `write_command` -- linearizable write; returns `RaftResponse` with the
///   log index that serves as the authoritative room version.
/// - `get_room_placement` -- enforces `ensure_linearizable()` internally;
///   callers cannot accidentally read stale data.
/// - `get_room_topology` / `get_node_capacity` -- hot-tier reads; may be up
///   to 100 ms stale; never used for placement decisions.
#[async_trait::async_trait]
pub trait ClusterStateStore: Send + Sync {
    // --- Strong tier (Raft) writes ---

    /// Submit a linearizable write command to the Raft cluster.
    ///
    /// Returns the full `RaftResponse` including the log index (room version)
    /// and outcome (Ok, RoomNotFound, Noop).
    async fn write_command(&self, cmd: RaftCommand) -> SfuResult<RaftResponse>;

    // --- Strong tier reads (linearizable) ---

    /// Linearizable read of room placement from the Raft state machine.
    ///
    /// Internally calls `ensure_linearizable()` before accessing local state --
    /// callers do not need to manage the linearizability barrier separately.
    async fn get_room_placement(
        &self,
        room_id: &RoomId,
    ) -> SfuResult<Option<RoomPlacement>>;

    // --- Hot tier (Gossip) reads ---

    /// Read a room topology snapshot from the gossip cache.
    ///
    /// Returns `None` if no entry exists or the entry has expired (TTL = 30 s).
    /// The control plane should fall back to `get_room_placement` on cache miss.
    fn get_room_topology(&self, room_id: &RoomId) -> Option<RoomTopology>;

    /// Read a node's capacity snapshot from the gossip cache.
    ///
    /// Returns `None` if no entry exists or the entry has expired (TTL = 5 s).
    fn get_node_capacity(&self, node_id: &NodeId) -> Option<NodeCapacity>;

    /// Assemble a full cluster snapshot from all non-expired gossip entries.
    ///
    /// Passed to the Policy Executor for placement scoring.
    fn get_cluster_snapshot(&self) -> ClusterSnapshot;

    // --- Hot tier writes ---

    /// Publish a gossip entry to the local cache and begin dissemination.
    fn publish_gossip(&self, key: &str, value: GossipEntry);

    // --- Event subscription ---

    /// Subscribe to Raft commit events.
    ///
    /// Used by the Subscription Engine to trigger recomputation on every
    /// committed placement change -- zero propagation delay.
    ///
    /// ## Handling `RecvError::Lagged`
    ///
    /// If the receiver falls more than 1 024 events behind, it receives
    /// `RecvError::Lagged(n)`.  The subscriber must:
    /// 1. Log the skipped count.
    /// 2. Call `subscribe_commits()` again to get a fresh receiver.
    /// 3. Re-read the current state from `get_room_placement()` to catch up.
    fn subscribe_commits(&self) -> broadcast::Receiver<RaftCommitEvent>;
}

// ---------------------------------------------------------------------------
// Runtime bootstrap
// ---------------------------------------------------------------------------

use crate::state::gossip::cache::GossipCache;
use crate::state::gossip::swim::{SwimConfig, SwimDaemon};
use crate::state::raft::client::SfuRaftClient;
use crate::state::raft::config::RaftStorageConfig;
use crate::state::raft::log_store::RedbRaftLogStore;
use crate::state::raft::network::SfuRaftNetworkFactory;
use crate::state::raft::store::{SfuStateMachine, SfuStateMachineWrapper};
use crate::state::store_impl::ClusterStateStoreImpl;
use openraft::BasicNode;
use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::sync::Mutex;

/// Configuration for bootstrapping both state store tiers.
///
/// ## Defaults
///
/// `StateStoreConfig::default()` sets up a single-node cluster suitable for
/// local development: Raft with `local_raft_id = 0`, no remote peers, SWIM
/// bound to `127.0.0.1:7946`.
///
/// ## Multi-node deployment
///
/// Populate `raft_peers` with all cluster members (including the local node)
/// and `swim_peers` with each peer's UDP gossip address.
pub struct StateStoreConfig {
    /// Raft log and snapshot storage configuration.
    pub raft:          RaftStorageConfig,
    /// SWIM failure-detection and gossip configuration.
    pub swim:          SwimConfig,
    /// Human-readable node identifier used in gossip and domain structs.
    pub local_node_id: NodeId,
    /// Numeric Raft node ID -- must be unique in the cluster.
    pub local_raft_id: u64,
    /// All Raft cluster members: `numeric_raft_id -> gRPC address`.
    ///
    /// Must include the local node.  When empty, `init()` auto-initialises
    /// a single-node cluster (development mode).
    pub raft_peers:    BTreeMap<u64, String>,
    /// SWIM gossip peers: `NodeId -> UDP socket address`.
    ///
    /// Seeds the SWIM member list at startup.  Empty in single-node mode.
    pub swim_peers:    HashMap<NodeId, SocketAddr>,
    /// Bind address for the inter-node Raft RPC gRPC server.
    ///
    /// **Required** when `raft_peers.len() > 1` (multi-node mode).
    /// Leave `None` for single-node / test deployments.
    pub rpc_bind_addr: Option<SocketAddr>,
}

impl Default for StateStoreConfig {
    fn default() -> Self {
        let local_addr = "127.0.0.1:7000".to_string();
        Self {
            raft:          RaftStorageConfig::default(),
            swim:          SwimConfig::default(),
            local_node_id: NodeId("sfu-node-0".to_string()),
            local_raft_id: 0,
            raft_peers:    BTreeMap::from([(0u64, local_addr)]),
            swim_peers:    HashMap::new(),
            rpc_bind_addr: None,
        }
    }
}

/// Bootstrap both state store tiers and return the unified store handle.
///
/// ## Bootstrap sequence
///
/// 1. Open (or create) the redb Raft log store.
/// 2. Construct the Raft state machine and wrapper.
/// 3. Build the openraft `Raft` handle.
/// 4. Auto-initialise a single-node Raft cluster when `raft_peers` has only
///    the local entry (idempotent -- ignored if already initialised).
/// 5. Subscribe to commits via `SfuRaftClient`.
/// 6. Construct `GossipCache` and `SwimDaemon`.
/// 7. Seed the SWIM member list from `cfg.swim_peers`.
/// 8. Spawn the SWIM daemon task and the gossip GC task.
/// 9. Return `Arc<dyn ClusterStateStore>`.
///
/// ## Error handling
///
/// Returns `SfuError::Internal` if any layer fails to initialise.
/// The caller (main binary) should treat this as fatal.
pub async fn init(cfg: &StateStoreConfig) -> SfuResult<Arc<dyn ClusterStateStore>> {
    // ---- 1. Raft log store ------------------------------------------------
    let log_store = RedbRaftLogStore::open(&cfg.raft)
        .map_err(|e| SfuError::Internal(format!("Failed to open Raft log store: {}", e)))?;

    // ---- 2. State machine -------------------------------------------------
    let sm = Arc::new(Mutex::new(SfuStateMachine::new()));
    let sm_wrapper = SfuStateMachineWrapper::new(Arc::clone(&sm), &cfg.raft);

    // ---- 3. openraft Raft handle ------------------------------------------
    let raft_config = Arc::new(
        openraft::Config {
            heartbeat_interval:    250,
            election_timeout_min:  500,
            election_timeout_max:  1_000,
            ..Default::default()
        }
        .validate()
        .map_err(|e| SfuError::Internal(format!("Invalid Raft config: {}", e)))?,
    );

    let raft = openraft::Raft::new(
        cfg.local_raft_id,
        raft_config,
        SfuRaftNetworkFactory::new(),
        log_store,
        sm_wrapper,
    )
    .await
    .map_err(|e| SfuError::Internal(format!("Raft::new failed: {}", e)))?;

    // ---- Multi-node Raft RPC server ----------------------------------------
    //
    // When raft_peers has more than one entry, spawn the Raft RPC tonic server
    // so peers can reach this node for AppendEntries / Vote / Snapshot RPCs.
    // `rpc_bind_addr` must be set in StateStoreConfig for this to work.
    if cfg.raft_peers.len() > 1 {
        let bind_addr = cfg.rpc_bind_addr.ok_or_else(|| {
            SfuError::Internal(
                "Multi-node Raft requires `rpc_bind_addr` to be set in StateStoreConfig. \
                 Set it to the local gRPC listen address (e.g. '0.0.0.0:5051')."
                    .to_string(),
            )
        })?;

        use crate::rpc::raft_server::RaftRpcServer;
        use crate::rpc::raft_proto::raft_service_server::RaftServiceServer;

        let raft_for_rpc = raft.clone();
        tokio::spawn(async move {
            let server = RaftRpcServer::new(raft_for_rpc);
            if let Err(e) = tonic::transport::Server::builder()
                .add_service(RaftServiceServer::new(server))
                .serve(bind_addr)
                .await
            {
                tracing::error!("Raft RPC server exited unexpectedly: {}", e);
            }
        });

        tracing::info!(
            %bind_addr,
            peers = cfg.raft_peers.len(),
            "Raft RPC server started"
        );
    }

    // ---- 4. Cluster initialisation (idempotent) ---------------------------
    //
    // Build the BTreeMap<u64, BasicNode> that openraft uses for leader election.
    // When raft_peers has only the local entry, this auto-forms a single-node
    // cluster. Calling initialize on an already-initialised node is a no-op
    // (openraft returns NotAllowed which we swallow).
    let init_nodes: BTreeMap<u64, BasicNode> = cfg
        .raft_peers
        .iter()
        .map(|(id, addr)| (*id, BasicNode { addr: addr.clone() }))
        .collect();

    // `initialize()` returns NotAllowed when the cluster is already formed
    // (e.g., on process restart with a persisted log) -- that is fine and
    // expected. Any other error means genuine misconfiguration (wrong peer
    // list, insufficient quorum, etc.) and must surface as a fatal error.
    match raft.initialize(init_nodes).await {
        Ok(_) => {
            tracing::info!("Raft cluster initialized successfully");
        }
        Err(e) => {
            use openraft::error::InitializeError;
            // openraft wraps the API error as RaftError::APIError.
            let already_init = matches!(
                &e,
                openraft::error::RaftError::APIError(InitializeError::NotAllowed(_))
            );
            if already_init {
                tracing::debug!("Raft cluster already initialized (persisted log found) -- skipping");
            } else {
                return Err(SfuError::Internal(format!(
                    "Raft initialize failed: {}. \
                     Verify that raft_peers is correct, all peers are reachable, \
                     and quorum is available.",
                    e
                )));
            }
        }
    }

    // ---- 5. Raft client ---------------------------------------------------
    let commit_tx = sm.lock().await.commit_sender();
    let raft_arc  = Arc::new(raft);
    let raft_client = Arc::new(SfuRaftClient::new(
        Arc::clone(&raft_arc),
        Arc::clone(&sm),
        commit_tx,
    ));

    // ---- 6. Gossip cache --------------------------------------------------
    let gossip = Arc::new(GossipCache::new());

    // ---- 7. SWIM daemon ---------------------------------------------------
    let (swim_daemon, _death_rx) = SwimDaemon::new(
        cfg.local_node_id.clone(),
        cfg.swim.clone(),
        Arc::clone(&gossip),
    )
    .await
    .map_err(|e| SfuError::Internal(format!("SwimDaemon bind failed: {}", e)))?;

    // Seed member list from config.
    for (node_id, addr) in &cfg.swim_peers {
        swim_daemon.add_member(node_id.clone(), *addr);
    }

    // ---- 8. Background tasks ----------------------------------------------

    // SWIM protocol loop.
    let swim_task = swim_daemon.clone();
    tokio::spawn(async move {
        swim_task.run().await;
    });

    // Gossip GC -- prune expired entries every 10 s.
    let gossip_gc = Arc::clone(&gossip);
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(std::time::Duration::from_secs(10));
        loop {
            ticker.tick().await;
            let removed = gossip_gc.gc_expired();
            if removed > 0 {
                tracing::debug!(removed, "GossipCache GC: removed expired entries");
            }
        }
    });

    // TODO: Wire _death_rx to Node Health Monitor when NHM is implemented.
    // For now, drain silently so the channel does not fill up.
    tokio::spawn(async move {
        let mut death_rx = _death_rx;
        while let Some(node_id) = death_rx.recv().await {
            tracing::warn!(node_id = %node_id.0, "NHM stub: node declared Dead (unhandled)");
        }
    });

    // ---- 9. Assemble and return -------------------------------------------
    let store = Arc::new(ClusterStateStoreImpl::new(
        raft_client,
        gossip,
        cfg.local_node_id.clone(),
    ));

    tracing::info!(
        local_node_id = %cfg.local_node_id.0,
        local_raft_id = cfg.local_raft_id,
        "ClusterStateStore initialised (Raft + SWIM gossip)"
    );

    Ok(store)
}
