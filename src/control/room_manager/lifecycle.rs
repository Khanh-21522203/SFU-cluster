//! Room lifecycle management: create, destroy, garbage collection.
//!
//! See `docs/control-plane/room-manager.md § Room Lifecycle`.

// TODO: Implement room idle GC:
//   - Check every 5 minutes for rooms with 0 active participants
//   - If idle for > 30 minutes, auto-destroy
//   - Emit metric: sfu_rooms_gc_total

// TODO: Implement room creation validation:
//   - max_participants sanity check
//   - placement_strategy validation
//   - policy_hints size limit
