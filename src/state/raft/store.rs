//! Raft state machine — the authoritative view of cluster placement state.
//!
//! openraft 0.10.x uses AFIT (native async fn in trait). Use plain
//! `async fn` in impl blocks — **not** `#[async_trait]`.
//!
//! ## Snapshot persistence (Phase 1)
//!
//! Snapshots are written to `{snapshot_dir}/snapshot.json` (data) and
//! `{snapshot_dir}/snapshot-meta.json` (metadata). On restart, the wrapper
//! checks for these files and loads them — allowing fast recovery without
//! replaying the full log.
//!
//! The snapshot encoding is plain JSON for readability and debuggability.
//! To migrate to a compact binary format (e.g. `bincode`, `postcard`),
//! only `SfuStateMachine::to_snapshot_bytes` and `restore_from_snapshot`
//! need to change.
//!
//! See `docs/control-plane/state-store.md § State Machine`.

use crate::state::raft::commands::{RaftCommand, RaftResponse, RaftOutcome};
use crate::state::raft::config::RaftStorageConfig;
use crate::state::raft::SfuTypeConfig;
use crate::types::*;
use openraft::{
    Snapshot, SnapshotMeta, StoredMembership,
    storage::{RaftStateMachine, RaftSnapshotBuilder, EntryResponder},
    type_config::alias::{EntryOf, LogIdOf, SnapshotOf, SnapshotMetaOf, StoredMembershipOf},
};
use serde::{Serialize, Deserialize};
use std::collections::HashMap;
use std::io::{self, Cursor};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::{broadcast, Mutex};
use futures_util::StreamExt;

// ---------------------------------------------------------------------------
// Commit events
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct RaftCommitEvent {
    pub command:  RaftCommand,
    pub version:  u64,
    pub topology: Option<RoomTopology>,
}

// ---------------------------------------------------------------------------
// Data structs
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RoomPlacement {
    pub room_id:      RoomId,
    pub config:       RoomConfig,
    pub participants: Vec<ParticipantPlacement>,
    pub version:      u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ParticipantPlacement {
    pub peer_id:      PeerId,
    pub node_id:      NodeId,
    pub state:        PeerState,
    pub joined_at_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeFailureRecord {
    pub node_id:        NodeId,
    pub detected_at_ms: i64,
    pub declared_by:    NodeId,
    pub rooms_affected: Vec<RoomId>,
}

/// Serializable snapshot of the state machine — written to disk and used
/// to restore state on restart instead of replaying the full log.
#[derive(Serialize, Deserialize, Default)]
pub struct StateMachineSnapshot {
    pub rooms:    HashMap<RoomId, RoomPlacement>,
    pub nodes:    HashMap<NodeId, NodeRegistration>,
    pub failures: HashMap<NodeId, NodeFailureRecord>,
}

// ---------------------------------------------------------------------------
// Snapshot metadata persisted alongside the data file
// ---------------------------------------------------------------------------

/// On-disk representation of the last committed snapshot's metadata.
///
/// Written to `{snapshot_dir}/snapshot-meta.json` whenever a snapshot is
/// built or installed. Read back on startup so `get_current_snapshot` can
/// serve the latest snapshot without re-scanning the log.
#[derive(Clone, Serialize, Deserialize)]
struct PersistedSnapshotMeta {
    /// openraft `SnapshotMeta` (last_log_id, last_membership, snapshot_id).
    meta: SnapshotMetaOf<SfuTypeConfig>,
}

// ---------------------------------------------------------------------------
// State machine
// ---------------------------------------------------------------------------

pub struct SfuStateMachine {
    pub(crate) rooms:             HashMap<RoomId, RoomPlacement>,
    pub(crate) nodes:             HashMap<NodeId, NodeRegistration>,
    pub(crate) failures:          HashMap<NodeId, NodeFailureRecord>,
    pub(crate) last_membership:   StoredMembershipOf<SfuTypeConfig>,
    pub(crate) last_applied_log:  Option<LogIdOf<SfuTypeConfig>>,
    commit_tx: broadcast::Sender<RaftCommitEvent>,
}

impl SfuStateMachine {
    pub fn new() -> Self {
        let (commit_tx, _) = broadcast::channel(1024);
        Self {
            rooms:            HashMap::new(),
            nodes:            HashMap::new(),
            failures:         HashMap::new(),
            last_membership:  StoredMembership::default(),
            last_applied_log: None,
            commit_tx,
        }
    }

    pub fn apply_single_entry(&mut self, entry: EntryOf<SfuTypeConfig>) -> RaftResponse {
        self.last_applied_log = Some(entry.log_id);
        match entry.payload {
            openraft::EntryPayload::Blank => {
                RaftResponse { log_index: entry.log_id.index, outcome: RaftOutcome::Noop }
            }
            openraft::EntryPayload::Normal(cmd) => {
                self.apply_command(cmd, entry.log_id.index)
            }
            openraft::EntryPayload::Membership(membership) => {
                self.last_membership = StoredMembership::new(Some(entry.log_id), membership);
                RaftResponse { log_index: entry.log_id.index, outcome: RaftOutcome::Noop }
            }
        }
    }

    fn apply_command(&mut self, cmd: RaftCommand, log_index: u64) -> RaftResponse {
        let (outcome, topology) = match &cmd {
            RaftCommand::CreateRoom { room_id, config } => {
                self.rooms.insert(room_id.clone(), RoomPlacement {
                    room_id: room_id.clone(), config: config.clone(),
                    participants: Vec::new(), version: log_index,
                });
                (RaftOutcome::Ok, None)
            }
            RaftCommand::DestroyRoom { room_id } => {
                self.rooms.remove(room_id);
                (RaftOutcome::Ok, None)
            }
            RaftCommand::PlaceParticipant { room_id, peer_id, node_id, joined_at_ms } => {
                match self.rooms.get_mut(room_id) {
                    None => (RaftOutcome::RoomNotFound(room_id.clone()), None),
                    Some(room) => {
                        room.participants.push(ParticipantPlacement {
                            peer_id: peer_id.clone(), node_id: node_id.clone(),
                            state: PeerState::Connecting, joined_at_ms: *joined_at_ms,
                        });
                        room.version = log_index;
                        let topo = build_topology(room);
                        (RaftOutcome::Ok, Some(topo))
                    }
                }
            }
            RaftCommand::EvictParticipant { room_id, peer_id } => {
                match self.rooms.get_mut(room_id) {
                    None => (RaftOutcome::RoomNotFound(room_id.clone()), None),
                    Some(room) => {
                        let before = room.participants.len();
                        room.participants.retain(|p| &p.peer_id != peer_id);
                        if room.participants.len() < before {
                            room.version = log_index;
                            let topo = build_topology(room);
                            (RaftOutcome::Ok, Some(topo))
                        } else {
                            (RaftOutcome::Ok, None)
                        }
                    }
                }
            }
            RaftCommand::RegisterNode { node_id, advertise_addr, region, data_center } => {
                self.nodes.insert(node_id.clone(), NodeRegistration {
                    node_id: node_id.clone(), advertise_addr: *advertise_addr,
                    region: region.clone(), data_center: data_center.clone(),
                });
                (RaftOutcome::Ok, None)
            }
            RaftCommand::DeregisterNode { node_id } => {
                self.nodes.remove(node_id);
                (RaftOutcome::Ok, None)
            }
            RaftCommand::DeclareNodeFailed { node_id, detected_at_ms, declared_by, rooms_affected } => {
                self.failures.insert(node_id.clone(), NodeFailureRecord {
                    node_id: node_id.clone(), detected_at_ms: *detected_at_ms,
                    declared_by: declared_by.clone(), rooms_affected: rooms_affected.clone(),
                });
                (RaftOutcome::Ok, None)
            }
        };

        let _ = self.commit_tx.send(RaftCommitEvent { command: cmd, version: log_index, topology });
        RaftResponse { log_index, outcome }
    }

    pub(crate) fn subscribe_commits(&self) -> broadcast::Receiver<RaftCommitEvent> {
        self.commit_tx.subscribe()
    }

    /// Clone the broadcast sender so callers can subscribe without locking.
    ///
    /// Used by `SfuRaftClient::new()` to store the sender separately,
    /// enabling lock-free `subscribe_commits()` calls on the client.
    pub fn commit_sender(&self) -> broadcast::Sender<RaftCommitEvent> {
        self.commit_tx.clone()
    }

    pub fn get_room(&self, room_id: &RoomId) -> Option<&RoomPlacement> {
        self.rooms.get(room_id)
    }

    /// Serialize the current state machine to JSON bytes.
    ///
    /// # Future migration
    /// Replace with `bincode::serialize` or `postcard::to_vec` for smaller files.
    pub fn to_snapshot_bytes(&self) -> Result<Vec<u8>, serde_json::Error> {
        serde_json::to_vec(&StateMachineSnapshot {
            rooms: self.rooms.clone(), nodes: self.nodes.clone(), failures: self.failures.clone(),
        })
    }

    pub fn restore_from_snapshot(&mut self, snap: StateMachineSnapshot) {
        self.rooms = snap.rooms; self.nodes = snap.nodes; self.failures = snap.failures;
    }
}

impl Default for SfuStateMachine {
    fn default() -> Self { Self::new() }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn build_topology(room: &RoomPlacement) -> RoomTopology {
    let mut participants = HashMap::with_capacity(room.participants.len());
    let mut node_groups: HashMap<NodeId, Vec<PeerId>> = HashMap::new();
    for p in &room.participants {
        let joined_at = unix_ms_to_instant(p.joined_at_ms);
        participants.insert(p.peer_id.clone(), ParticipantState {
            peer_id: p.peer_id.clone(), node: p.node_id.clone(),
            publisher_tracks: Vec::new(), subscriptions: Vec::new(),
            joined_at, state: p.state,
        });
        node_groups.entry(p.node_id.clone()).or_default().push(p.peer_id.clone());
    }
    RoomTopology {
        room_id: room.room_id.clone(), participants, node_groups,
        relay_graph: Vec::new(), version: room.version,
    }
}

fn unix_ms_to_instant(unix_ms: i64) -> Instant {
    let now_ms = SystemTime::now().duration_since(UNIX_EPOCH)
        .unwrap_or_default().as_millis() as i64;
    let elapsed = (now_ms - unix_ms).max(0) as u64;
    Instant::now() - Duration::from_millis(elapsed)
}

fn ioerr(msg: impl std::fmt::Display) -> io::Error {
    io::Error::new(io::ErrorKind::Other, msg.to_string())
}

// ---------------------------------------------------------------------------
// Snapshot I/O helpers
// ---------------------------------------------------------------------------

fn data_path(dir: &PathBuf) -> PathBuf { dir.join("snapshot.json") }
fn meta_path(dir: &PathBuf) -> PathBuf { dir.join("snapshot-meta.json") }

async fn write_snapshot_to_disk(
    dir: &PathBuf,
    meta: &SnapshotMetaOf<SfuTypeConfig>,
    bytes: &[u8],
) -> io::Result<()> {
    tokio::fs::create_dir_all(dir).await?;
    tokio::fs::write(data_path(dir), bytes).await?;
    let meta_bytes = serde_json::to_vec(&PersistedSnapshotMeta { meta: meta.clone() })
        .map_err(ioerr)?;
    tokio::fs::write(meta_path(dir), meta_bytes).await?;
    Ok(())
}

fn try_load_snapshot_meta_sync(dir: &PathBuf) -> Option<PersistedSnapshotMeta> {
    let bytes = std::fs::read(meta_path(dir)).ok()?;
    serde_json::from_slice(&bytes).ok()
}

// ---------------------------------------------------------------------------
// Shared snapshot state between builder and wrapper
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct SharedSnapshot {
    meta: SnapshotMetaOf<SfuTypeConfig>,
}

// ---------------------------------------------------------------------------
// RaftSnapshotBuilder (native async fn — no #[async_trait])
// ---------------------------------------------------------------------------

pub struct SfuSnapshotBuilder {
    inner:         Arc<Mutex<SfuStateMachine>>,
    snapshot_dir:  PathBuf,
    last_snapshot: Arc<Mutex<Option<SharedSnapshot>>>,
}

impl RaftSnapshotBuilder<SfuTypeConfig> for SfuSnapshotBuilder {
    async fn build_snapshot(&mut self) -> Result<SnapshotOf<SfuTypeConfig>, io::Error> {
        // Serialize state — hold lock only for the copy, then release.
        let (bytes, meta) = {
            let sm = self.inner.lock().await;
            let bytes = sm.to_snapshot_bytes().map_err(ioerr)?;
            let snapshot_id = format!(
                "snapshot-{}",
                sm.last_applied_log.map(|l| l.index).unwrap_or(0)
            );
            let meta = SnapshotMeta {
                last_log_id:    sm.last_applied_log,
                last_membership: sm.last_membership.clone(),
                snapshot_id,
            };
            (bytes, meta)
        };

        // Persist to disk.
        write_snapshot_to_disk(&self.snapshot_dir, &meta, &bytes).await?;

        // Update the shared pointer so get_current_snapshot can serve it.
        *self.last_snapshot.lock().await = Some(SharedSnapshot { meta: meta.clone() });

        Ok(Snapshot { meta, snapshot: Cursor::new(bytes) })
    }
}

// ---------------------------------------------------------------------------
// RaftStateMachine wrapper (native async fn — no #[async_trait])
// ---------------------------------------------------------------------------

pub struct SfuStateMachineWrapper {
    pub inner:         Arc<Mutex<SfuStateMachine>>,
    snapshot_dir:      PathBuf,
    last_snapshot:     Arc<Mutex<Option<SharedSnapshot>>>,
}

impl SfuStateMachineWrapper {
    /// Construct with explicit config.
    ///
    /// Tries to load existing snapshot metadata from disk on startup
    /// (synchronous I/O, called once at boot time).
    pub fn new(sm: Arc<Mutex<SfuStateMachine>>, config: &RaftStorageConfig) -> Self {
        let last_snapshot = try_load_snapshot_meta_sync(&config.snapshot_dir)
            .map(|p| SharedSnapshot { meta: p.meta });
        Self {
            inner:         sm,
            snapshot_dir:  config.snapshot_dir.clone(),
            last_snapshot: Arc::new(Mutex::new(last_snapshot)),
        }
    }
}

impl RaftStateMachine<SfuTypeConfig> for SfuStateMachineWrapper {
    type SnapshotBuilder = SfuSnapshotBuilder;

    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogIdOf<SfuTypeConfig>>, StoredMembershipOf<SfuTypeConfig>), io::Error> {
        let sm = self.inner.lock().await;
        Ok((sm.last_applied_log, sm.last_membership.clone()))
    }

    async fn apply<Strm>(&mut self, mut entries: Strm) -> Result<(), io::Error>
    where
        Strm: futures_util::Stream<Item = Result<EntryResponder<SfuTypeConfig>, io::Error>>
                + Unpin + Send,
    {
        let mut sm = self.inner.lock().await;
        while let Some(item) = entries.next().await {
            let (entry, responder): (_, Option<_>) = item?;
            let resp = sm.apply_single_entry(entry);
            if let Some(r) = responder {
                r.send(resp);
            }
        }
        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        SfuSnapshotBuilder {
            inner:         Arc::clone(&self.inner),
            snapshot_dir:  self.snapshot_dir.clone(),
            last_snapshot: Arc::clone(&self.last_snapshot),
        }
    }

    async fn begin_receiving_snapshot(
        &mut self,
    ) -> Result<<SfuTypeConfig as openraft::RaftTypeConfig>::SnapshotData, io::Error> {
        Ok(Cursor::new(Vec::new()))
    }

    async fn install_snapshot(
        &mut self,
        meta:     &SnapshotMetaOf<SfuTypeConfig>,
        snapshot: <SfuTypeConfig as openraft::RaftTypeConfig>::SnapshotData,
    ) -> Result<(), io::Error> {
        let bytes = snapshot.into_inner();

        // Apply to in-memory state machine.
        let snap: StateMachineSnapshot = serde_json::from_slice(&bytes)
            .map_err(ioerr)?;
        let mut sm = self.inner.lock().await;
        sm.restore_from_snapshot(snap);
        sm.last_applied_log = meta.last_log_id;
        sm.last_membership  = meta.last_membership.clone();
        drop(sm);

        // Persist so we can serve it after restart.
        write_snapshot_to_disk(&self.snapshot_dir, meta, &bytes).await?;
        *self.last_snapshot.lock().await = Some(SharedSnapshot { meta: meta.clone() });

        Ok(())
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<SnapshotOf<SfuTypeConfig>>, io::Error> {
        let guard = self.last_snapshot.lock().await;
        let Some(shared) = guard.as_ref() else { return Ok(None) };
        let meta = shared.meta.clone();
        drop(guard);

        // Read data file from disk.
        let path = data_path(&self.snapshot_dir);
        let bytes = match tokio::fs::read(&path).await {
            Ok(b) => b,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e),
        };

        Ok(Some(Snapshot { meta, snapshot: Cursor::new(bytes) }))
    }
}
