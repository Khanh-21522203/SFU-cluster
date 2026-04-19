//! Redb-backed Raft log storage (`RaftLogStorage` + `RaftLogReader` impls).
//!
//! Replaces the in-memory `MemRaftLogStore` with a durable redb database.
//! Two tables are stored in `{log_db_path}`:
//!
//! | Table | Key    | Value                               |
//! |-------|--------|-------------------------------------|
//! | `log` | `u64`  | `serde_json`-encoded `EntryOf<C>`   |
//! | `meta`| `&str` | raw bytes (vote or last_purged JSON) |
//!
//! ## Production notes
//!
//! redb operations are synchronous. For the small I/O involved in Raft log
//! operations (individual entries, not bulk scans), this is fine to call
//! from async fns. Large batch appends use `spawn_blocking`.
//!
//! See `docs/control-plane/state-store.md § Log Store`.

use crate::state::raft::SfuTypeConfig;
use crate::state::raft::config::RaftStorageConfig;
use openraft::{
    LogState,
    type_config::alias::{EntryOf, LogIdOf, VoteOf},
};
use openraft::storage::IOFlushed;
use redb::{Database, ReadableTable, TableDefinition};
use std::fmt::Debug;
use std::io;
use std::ops::RangeBounds;
use std::sync::Arc;

// ---------------------------------------------------------------------------
// Table definitions
// ---------------------------------------------------------------------------

/// Raft log: `log_index (u64)` → `serde_json entry bytes`.
const LOG: TableDefinition<u64, &[u8]> = TableDefinition::new("log");

/// Meta table: key `"vote"` → serialized `VoteOf<SfuTypeConfig>`.
///             key `"last_purged"` → serialized `LogIdOf<SfuTypeConfig>`.
const META: TableDefinition<&str, &[u8]> = TableDefinition::new("meta");

// ---------------------------------------------------------------------------
// Error conversion helper
// ---------------------------------------------------------------------------

fn re(e: impl std::fmt::Display) -> io::Error {
    io::Error::new(io::ErrorKind::Other, e.to_string())
}

// ---------------------------------------------------------------------------
// Public log store — implements RaftLogStorage
// ---------------------------------------------------------------------------

/// Durable Raft log backed by redb.
///
/// The `Arc<Database>` is cheap to clone and share with the log reader.
#[derive(Clone)]
pub struct RedbRaftLogStore {
    db: Arc<Database>,
}

impl RedbRaftLogStore {
    /// Open (or create) the redb database at `config.log_db_path`,
    /// creating the log and meta tables if they do not yet exist.
    pub fn open(config: &RaftStorageConfig) -> io::Result<Self> {
        // Ensure parent directory exists.
        if let Some(parent) = config.log_db_path.parent() {
            std::fs::create_dir_all(parent).map_err(re)?;
        }

        let db = Database::create(&config.log_db_path).map_err(re)?;

        // Bootstrap tables (no-op if they already exist).
        let txn = db.begin_write().map_err(re)?;
        txn.open_table(LOG).map_err(re)?;
        txn.open_table(META).map_err(re)?;
        txn.commit().map_err(re)?;

        Ok(Self { db: Arc::new(db) })
    }
}

// ---------------------------------------------------------------------------
// RaftLogReader (native async fn — no #[async_trait])
// ---------------------------------------------------------------------------

pub struct RedbRaftLogReader {
    db: Arc<Database>,
}

impl openraft::storage::RaftLogReader<SfuTypeConfig> for RedbRaftLogReader {
    async fn try_get_log_entries<RB>(&mut self, range: RB)
        -> Result<Vec<EntryOf<SfuTypeConfig>>, io::Error>
    where
        RB: RangeBounds<u64> + Clone + Debug + Send,
    {
        use std::ops::Bound;
        // Convert to owned bounds before spawn_blocking (ensures 'static).
        let start = range.start_bound().cloned();
        let end   = range.end_bound().cloned();
        let db = Arc::clone(&self.db);
        tokio::task::spawn_blocking(move || {
            let range = (start, end);
            let read_txn = db.begin_read().map_err(re)?;
            let table = read_txn.open_table(LOG).map_err(re)?;
            let mut entries = Vec::new();
            for result in table.range(range).map_err(re)? {
                let (_, v) = result.map_err(re)?;
                let entry: EntryOf<SfuTypeConfig> =
                    serde_json::from_slice(v.value()).map_err(re)?;
                entries.push(entry);
            }
            Ok(entries)
        })
        .await
        .map_err(re)?
    }

    async fn read_vote(&mut self) -> Result<Option<VoteOf<SfuTypeConfig>>, io::Error> {
        let db = Arc::clone(&self.db);
        tokio::task::spawn_blocking(move || {
            let read_txn = db.begin_read().map_err(re)?;
            let table = read_txn.open_table(META).map_err(re)?;
            match table.get("vote").map_err(re)? {
                None => Ok(None),
                Some(v) => {
                    let vote: VoteOf<SfuTypeConfig> =
                        serde_json::from_slice(v.value()).map_err(re)?;
                    Ok(Some(vote))
                }
            }
        })
        .await
        .map_err(re)?
    }
}

// ---------------------------------------------------------------------------
// RaftLogStorage (native async fn — no #[async_trait])
// ---------------------------------------------------------------------------

impl openraft::storage::RaftLogStorage<SfuTypeConfig> for RedbRaftLogStore {
    type LogReader = RedbRaftLogReader;

    async fn get_log_state(&mut self) -> Result<LogState<SfuTypeConfig>, io::Error> {
        let db = Arc::clone(&self.db);
        tokio::task::spawn_blocking(move || {
            let read_txn = db.begin_read().map_err(re)?;
            let log_table = read_txn.open_table(LOG).map_err(re)?;
            let meta_table = read_txn.open_table(META).map_err(re)?;

            // last_purged_log_id
            let last_purged = match meta_table.get("last_purged").map_err(re)? {
                None => None,
                Some(v) => Some(
                    serde_json::from_slice::<LogIdOf<SfuTypeConfig>>(v.value()).map_err(re)?
                ),
            };

            // last_log_id — the last key in the LOG table
            let last_log = match log_table.last().map_err(re)? {
                None => None,
                Some((_, v)) => Some(
                    serde_json::from_slice::<EntryOf<SfuTypeConfig>>(v.value())
                        .map_err(re)?
                        .log_id
                ),
            };

            Ok(LogState { last_purged_log_id: last_purged, last_log_id: last_log })
        })
        .await
        .map_err(re)?
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        RedbRaftLogReader { db: Arc::clone(&self.db) }
    }

    async fn save_vote(&mut self, vote: &VoteOf<SfuTypeConfig>) -> Result<(), io::Error> {
        let db = Arc::clone(&self.db);
        let bytes = serde_json::to_vec(vote).map_err(re)?;
        tokio::task::spawn_blocking(move || {
            let txn = db.begin_write().map_err(re)?;
            {
                let mut table = txn.open_table(META).map_err(re)?;
                table.insert("vote", bytes.as_slice()).map_err(re)?;
            }
            txn.commit().map_err(re)?;
            Ok(())
        })
        .await
        .map_err(re)?
    }

    async fn append<I>(&mut self, entries: I, callback: IOFlushed<SfuTypeConfig>)
        -> Result<(), io::Error>
    where
        I: IntoIterator<Item = EntryOf<SfuTypeConfig>> + Send,
        I::IntoIter: Send,
    {
        // Collect + serialize outside spawn_blocking (avoids Send bound issues).
        let serialized: Vec<(u64, Vec<u8>)> = entries
            .into_iter()
            .map(|e| {
                let bytes = serde_json::to_vec(&e).map_err(re)?;
                Ok::<_, io::Error>((e.log_id.index, bytes))
            })
            .collect::<Result<_, _>>()?;

        let db = Arc::clone(&self.db);
        tokio::task::spawn_blocking(move || {
            let txn = db.begin_write().map_err(re)?;
            {
                let mut table = txn.open_table(LOG).map_err(re)?;
                for (index, bytes) in &serialized {
                    table.insert(*index, bytes.as_slice()).map_err(re)?;
                }
            }
            txn.commit().map_err(re)?;
            Ok::<_, io::Error>(())
        })
        .await
        .map_err(re)??;

        // Signal flush completion to openraft after the commit.
        callback.io_completed(Ok(()));
        Ok(())
    }

    /// Remove all log entries **after** `last_log_id`.
    /// If `last_log_id` is `None`, remove all entries.
    async fn truncate_after(
        &mut self,
        last_log_id: Option<LogIdOf<SfuTypeConfig>>,
    ) -> Result<(), io::Error> {
        let db = Arc::clone(&self.db);
        tokio::task::spawn_blocking(move || {
            let txn = db.begin_write().map_err(re)?;
            {
                let mut table = txn.open_table(LOG).map_err(re)?;
                let keys_to_remove: Vec<u64> = match last_log_id {
                    None => {
                        table.range(0_u64..).map_err(re)?
                            .map(|r| r.map(|(k, _)| k.value()).map_err(re))
                            .collect::<Result<_, _>>()?
                    }
                    Some(id) => {
                        table.range((id.index + 1)..).map_err(re)?
                            .map(|r| r.map(|(k, _)| k.value()).map_err(re))
                            .collect::<Result<_, _>>()?
                    }
                };
                for k in keys_to_remove {
                    table.remove(k).map_err(re)?;
                }
            }
            txn.commit().map_err(re)?;
            Ok(())
        })
        .await
        .map_err(re)?
    }

    /// Discard log entries with index ≤ `log_id.index`.
    /// Records the purge boundary in the META table.
    async fn purge(&mut self, log_id: LogIdOf<SfuTypeConfig>) -> Result<(), io::Error> {
        let db = Arc::clone(&self.db);
        let purge_bytes = serde_json::to_vec(&log_id).map_err(re)?;
        tokio::task::spawn_blocking(move || {
            let txn = db.begin_write().map_err(re)?;
            {
                let mut log_table = txn.open_table(LOG).map_err(re)?;
                let keys_to_remove: Vec<u64> = log_table
                    .range(0_u64..=log_id.index).map_err(re)?
                    .map(|r| r.map(|(k, _)| k.value()).map_err(re))
                    .collect::<Result<_, _>>()?;
                for k in keys_to_remove {
                    log_table.remove(k).map_err(re)?;
                }

                let mut meta_table = txn.open_table(META).map_err(re)?;
                meta_table.insert("last_purged", purge_bytes.as_slice()).map_err(re)?;
            }
            txn.commit().map_err(re)?;
            Ok(())
        })
        .await
        .map_err(re)?
    }
}
