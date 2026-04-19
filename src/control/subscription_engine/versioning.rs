//! Subscription plan versioning — ensures ordered application.

// TODO: Implement version scheme:
//   version = room_topology_version × 10000 + subscriber_seq
//
// SFU nodes apply only if new_version > current_version.
// This prevents out-of-order updates from stale recomputes.

// TODO: Implement VersionTracker:
//   - Per-room atomic counter
//   - Per-node last-pushed version tracking
//   - Conflict detection (if node rejects version → resync)
