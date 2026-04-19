//! Multi-node topology tracking for rooms.
//!
//! Maintains an in-memory view of which participants are on which nodes
//! for each room. Used by the Subscription Engine and CascadeRoutingPolicy.
//!
//! See `docs/control-plane/room-manager.md § Topology Tracking`.

// TODO: Implement topology view that combines Raft state + gossip state
// TODO: Implement topology diff detection (for triggering SE recomputes)
// TODO: Implement node group summarization (per-room, per-node peer lists)
