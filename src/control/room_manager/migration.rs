//! Migration coordinator — 4-phase participant migration protocol.
//!
//! Phase 1: PREPARE — allocate ICE credentials on new node
//! Phase 2: PRE_RELAY — open relay streams from old node to new node
//! Phase 3: ICE_RESTART — signal client to reconnect to new node
//! Phase 4: COMPLETE — tear down old-node resources, update placement
//!
//! See `docs/control-plane/room-manager.md § Migration Protocol`.

// TODO: Implement MigrationCoordinator struct
// TODO: Implement 4-phase state machine
// TODO: Implement migration timeout (30 s per migration)
// TODO: Implement migration rate limiter (max 10% of node's peers concurrently)
// TODO: Implement migration rollback (if Phase 3 fails, revert to old node)
// TODO: Emit metrics: sfu_migration_total, sfu_migration_ms
