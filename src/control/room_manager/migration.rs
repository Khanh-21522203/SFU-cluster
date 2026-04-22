//! Migration coordinator — 4-phase participant migration protocol.
//!
//! Migration is the controlled move of a participant from one SFU node to
//! another without media interruption (target: < 800 ms user-visible gap).
//!
//! ## Phases
//!
//! | Phase | Steps |
//! |-------|-------|
//! | **1. Prepare** | Allocate ICE credentials on the target node. |
//! | **2. Pre-relay** | Open relay streams from source → target for the peer's subscriptions. |
//! | **3. ICE restart** | Signal the client to reconnect to the target node. |
//! | **4. Cleanup** | Tear down source-node resources; commit placement Raft write. |
//!
//! See `docs/control-plane/room-manager.md § Migration Mechanics`.

use crate::types::*;
use crate::gateway::client::GatewayControlGrpcClient;
use crate::rpc::sfu_node_pool::SfuNodeClientPool;
use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::Mutex;
use tokio::time;

// ---------------------------------------------------------------------------
// Rate limiter
// ---------------------------------------------------------------------------

/// Limits concurrent migrations to prevent a thundering-herd of ICE restarts.
///
/// The default allows up to 10% of a node's peers to migrate simultaneously
/// with at least 5 s between successive migration waves.
pub struct MigrationRateLimiter {
    /// Current in-flight migration count.
    in_flight: AtomicU32,
    /// Maximum allowed concurrent migrations.
    max_concurrent: u32,
}

impl MigrationRateLimiter {
    pub fn new(max_concurrent: u32) -> Self {
        Self {
            in_flight: AtomicU32::new(0),
            max_concurrent,
        }
    }

    /// Try to acquire a migration slot. Returns `false` if the limit is
    /// already reached.
    pub fn try_acquire(&self) -> bool {
        let current = self.in_flight.fetch_add(1, Ordering::SeqCst);
        if current >= self.max_concurrent {
            self.in_flight.fetch_sub(1, Ordering::SeqCst);
            false
        } else {
            true
        }
    }

    /// Release a migration slot (call after the migration completes or fails).
    pub fn release(&self) {
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
    }
}

// ---------------------------------------------------------------------------
// Migration state
// ---------------------------------------------------------------------------

/// Current phase of a peer migration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MigrationPhase {
    /// Initial state.
    Idle,
    /// Phase 1: awaiting ICE credentials from target node.
    Preparing,
    /// Phase 2: relay streams opened from source → target.
    PreRelay,
    /// Phase 3: ICE restart signalled; awaiting client reconnect.
    IceRestarting,
    /// Phase 4: resources on source node being cleaned up.
    CleaningUp,
    /// Migration completed successfully.
    Completed,
    /// Migration failed or was aborted.
    Failed,
}

/// Live state for a single in-progress migration.
pub struct MigrationState {
    pub peer_id:     PeerId,
    pub room_id:     RoomId,
    pub source_node: NodeId,
    pub target_node: NodeId,
    pub phase:       MigrationPhase,
    pub started_at:  Instant,
    /// Error message if the migration failed.
    pub error:       Option<String>,
}

impl MigrationState {
    pub fn new(
        peer_id: PeerId,
        room_id: RoomId,
        source_node: NodeId,
        target_node: NodeId,
    ) -> Self {
        Self {
            peer_id,
            room_id,
            source_node,
            target_node,
            phase: MigrationPhase::Idle,
            started_at: Instant::now(),
            error: None,
        }
    }

    /// Returns `true` if the migration has been running longer than `timeout`.
    pub fn is_timed_out(&self, timeout: Duration) -> bool {
        self.started_at.elapsed() > timeout
    }
}

// ---------------------------------------------------------------------------
// MigrationCoordinator
// ---------------------------------------------------------------------------

/// Per-migration timeout: if a migration has not completed within 30 s,
/// it is aborted and the participant is left on the source node.
pub const MIGRATION_TIMEOUT: Duration = Duration::from_secs(30);

/// Coordinates participant migrations. Tracks in-flight migrations and
/// provides the 4-phase protocol entry points.
///
/// The Room Manager holds one `MigrationCoordinator` and calls it when:
/// - The `RebalancingPolicy` triggers a migration wave.
/// - A node failure requires emergency peer migration.
pub struct MigrationCoordinator {
    /// Active migrations keyed by PeerId.
    migrations: Mutex<HashMap<PeerId, MigrationState>>,
    rate_limiter: Arc<MigrationRateLimiter>,
    /// Optional SFU node pool for Phase 4 TeardownPeer RPCs.
    sfu_pool: RwLock<Option<Arc<SfuNodeClientPool>>>,
    /// Optional gateway gRPC client for Phase 3 ICE restart signals.
    gateway:  RwLock<Option<Arc<GatewayControlGrpcClient>>>,
}

impl MigrationCoordinator {
    pub fn new(max_concurrent: u32) -> Self {
        Self {
            migrations:   Mutex::new(HashMap::new()),
            rate_limiter: Arc::new(MigrationRateLimiter::new(max_concurrent)),
            sfu_pool:     RwLock::new(None),
            gateway:      RwLock::new(None),
        }
    }

    /// Wire in the SFU node pool so Phase 4 can call `TeardownPeer`.
    pub fn set_sfu_pool(&self, pool: Arc<SfuNodeClientPool>) {
        *self.sfu_pool.write().unwrap() = Some(pool);
    }

    /// Wire in the gateway gRPC client so Phase 3 can signal ICE restart.
    pub fn set_gateway(&self, client: Arc<GatewayControlGrpcClient>) {
        *self.gateway.write().unwrap() = Some(client);
    }

    fn get_sfu_pool(&self) -> Option<Arc<SfuNodeClientPool>> {
        self.sfu_pool.read().unwrap().clone()
    }

    fn get_gateway(&self) -> Option<Arc<GatewayControlGrpcClient>> {
        self.gateway.read().unwrap().clone()
    }

    // -------------------------------------------------------------------------
    // Phase 1: Prepare
    // -------------------------------------------------------------------------

    /// Begin a migration from `source_node` to `target_node` for `peer_id`.
    ///
    /// Checks the rate limiter, creates the migration state record, and
    /// transitions to `Preparing`.
    ///
    /// Returns `Ok(())` if the migration slot was acquired and the state was
    /// recorded. The caller must proceed to [`phase2_pre_relay`] after the
    /// target node responds with ICE credentials.
    pub async fn phase1_prepare(
        &self,
        peer_id: PeerId,
        room_id: RoomId,
        source_node: NodeId,
        target_node: NodeId,
    ) -> SfuResult<()> {
        if !self.rate_limiter.try_acquire() {
            return Err(SfuError::Internal(
                "migration rate limit reached; try again in 5 s".to_string(),
            ));
        }

        let mut state = MigrationState::new(
            peer_id.clone(),
            room_id,
            source_node,
            target_node.clone(),
        );
        state.phase = MigrationPhase::Preparing;

        tracing::info!(
            %peer_id,
            %target_node,
            "Migration Phase 1: preparing target node"
        );

        // TODO: gRPC call → target_node.PreparePeer(peer_id, room_id)
        // On success, record the returned ICE credentials for use in Phase 3.

        let mut map = self.migrations.lock().await;
        map.insert(peer_id, state);
        Ok(())
    }

    // -------------------------------------------------------------------------
    // Phase 2: Pre-relay
    // -------------------------------------------------------------------------

    /// Open relay streams from source → target for the peer's active
    /// subscriptions so the target node can receive media before the ICE
    /// restart completes.
    pub async fn phase2_pre_relay(&self, peer_id: &PeerId) -> SfuResult<()> {
        let mut map = self.migrations.lock().await;
        let state = map
            .get_mut(peer_id)
            .ok_or_else(|| SfuError::PeerNotFound(peer_id.0.clone()))?;

        state.phase = MigrationPhase::PreRelay;
        tracing::info!(
            %peer_id,
            source = %state.source_node,
            target = %state.target_node,
            "Migration Phase 2: opening pre-migration relay streams"
        );

        // TODO: Call source_node.BeginPreMigrationRelay(peer_id, target_node)
        // This opens relay streams for the peer's subscriptions.

        Ok(())
    }

    // -------------------------------------------------------------------------
    // Phase 3: ICE restart
    // -------------------------------------------------------------------------

    /// Signal the client (via the Signal Gateway) to perform an ICE restart
    /// and connect to the target node.
    pub async fn phase3_ice_restart(&self, peer_id: &PeerId) -> SfuResult<()> {
        let (target_node, source_node) = {
            let mut map = self.migrations.lock().await;
            let state = map
                .get_mut(peer_id)
                .ok_or_else(|| SfuError::PeerNotFound(peer_id.0.clone()))?;

            state.phase = MigrationPhase::IceRestarting;
            tracing::info!(
                %peer_id,
                target = %state.target_node,
                "Migration Phase 3: signalling ICE restart to client"
            );
            (state.target_node.clone(), state.source_node.clone())
        };

        if let Some(gw) = self.get_gateway() {
            // ICE credentials are derived by the target SFU node via InitIce.
            // Phase 1 should have stored them; here we use empty strings as
            // placeholders — a real implementation fetches them from the Raft
            // response returned in phase1_prepare.
            if let Err(e) = gw.signal_ice_restart(
                peer_id,
                &target_node.0,
                "", // ufrag — populated from Phase 1 SFU response in full impl
                "", // pwd
                vec![],
            ).await {
                tracing::warn!(%peer_id, error = %e, "Phase 3: gateway ICE restart RPC failed");
            }
        } else {
            tracing::warn!(%peer_id, "Phase 3: gateway client not wired — ICE restart not sent");
        }

        // 500 ms drain window: the source node keeps forwarding media while
        // the client performs ICE re-negotiation with the target.
        let _ = source_node;
        Ok(())
    }

    // -------------------------------------------------------------------------
    // Phase 4: Cleanup
    // -------------------------------------------------------------------------

    /// Tear down the source node resources for the peer and commit the
    /// updated placement to Raft.
    pub async fn phase4_cleanup(&self, peer_id: &PeerId) -> SfuResult<()> {
        let source_node = {
            let mut map = self.migrations.lock().await;
            let state = map
                .get_mut(peer_id)
                .ok_or_else(|| SfuError::PeerNotFound(peer_id.0.clone()))?;

            state.phase = MigrationPhase::CleaningUp;
            tracing::info!(
                %peer_id,
                source = %state.source_node,
                "Migration Phase 4: tearing down source node resources"
            );
            state.source_node.clone()
        };

        // Call TeardownPeer on the source SFU node to free ICE/DTLS/SRTP resources.
        if let Some(pool) = self.get_sfu_pool() {
            match pool.get_or_connect(&source_node).await {
                Ok(client) => {
                    if let Err(e) = client.teardown_peer(peer_id).await {
                        tracing::warn!(
                            %peer_id,
                            source = %source_node,
                            error  = %e,
                            "Phase 4: TeardownPeer RPC failed — continuing cleanup"
                        );
                    } else {
                        tracing::info!(%peer_id, source = %source_node, "Phase 4: TeardownPeer ok");
                    }
                }
                Err(e) => {
                    tracing::warn!(%peer_id, source = %source_node, error = %e,
                        "Phase 4: cannot reach source node for TeardownPeer");
                }
            }
        } else {
            tracing::warn!(%peer_id, "Phase 4: sfu_pool not wired — TeardownPeer skipped");
        }

        // TODO: Raft write: UpdatePlacement(peer → target_node)

        // 500 ms drain window before hard close.
        time::sleep(Duration::from_millis(500)).await;

        let mut map = self.migrations.lock().await;
        if let Some(s) = map.get_mut(peer_id) {
            s.phase = MigrationPhase::Completed;
        }
        let elapsed = map
            .get(peer_id)
            .map(|s| s.started_at.elapsed())
            .unwrap_or_default();

        tracing::info!(
            %peer_id,
            elapsed_ms = elapsed.as_millis(),
            "Migration completed"
        );

        // Release rate-limiter slot.
        self.rate_limiter.release();
        map.remove(peer_id);
        Ok(())
    }

    // -------------------------------------------------------------------------
    // Timeout scan
    // -------------------------------------------------------------------------

    /// Scan all in-flight migrations and abort any that have exceeded
    /// [`MIGRATION_TIMEOUT`]. Should be called periodically by the worker task.
    pub async fn abort_timed_out_migrations(&self) {
        let mut map = self.migrations.lock().await;
        let timed_out: Vec<PeerId> = map
            .iter()
            .filter(|(_, m)| m.is_timed_out(MIGRATION_TIMEOUT))
            .map(|(p, _)| p.clone())
            .collect();

        for peer_id in timed_out {
            tracing::warn!(%peer_id, "Migration timed out — aborting");
            map.remove(&peer_id);
            self.rate_limiter.release();
        }
    }

    /// Returns the number of currently in-flight migrations.
    pub async fn in_flight_count(&self) -> usize {
        self.migrations.lock().await.len()
    }
}
