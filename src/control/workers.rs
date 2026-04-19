//! Background workers — periodic tasks running on the control plane.
//!
//! | Worker              | Interval | Task                                     |
//! |---------------------|----------|------------------------------------------|
//! | Heartbeat sender    | 1 s      | Publish node capacity to gossip          |
//! | Session GC          | 5 min    | Destroy rooms idle > 30 min              |
//! | Relay audit         | 60 s     | Close orphaned relay streams             |
//! | Metrics collector   | 10 s     | Publish control plane metrics            |
//! | Gossip GC           | 10 s     | Remove expired gossip entries            |
//!
//! See `docs/architecture.md § Background Workers`.

// TODO: Implement WorkerManager that spawns all background tasks
// TODO: Implement graceful shutdown (join all worker tasks on SIGTERM)

// TODO: heartbeat_sender:
//   - Every 1 s: collect local node stats (CPU, streams, BW, rooms, peers)
//   - Publish to gossip cache with TTL = 5 s
//   - Key: "node/capacity/{node_id}"

// TODO: session_gc:
//   - Every 5 min: scan all rooms
//   - If room.participants.len() == 0 and idle_since > 30 min: destroy_room()
//   - Metric: sfu_rooms_gc_total

// TODO: relay_audit:
//   - Every 60 s: compare active relay streams vs relay demand matrix
//   - Close any streams not in the demand matrix (orphans from failed recomputes)
//   - Metric: sfu_relay_orphan_closed_total

// TODO: gossip_gc:
//   - Every 10 s: call gossip_cache.gc_expired()
//   - Metric: sfu_gossip_expired_total
