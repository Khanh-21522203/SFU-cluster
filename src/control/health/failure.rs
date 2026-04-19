//! Failure declaration flow — from DEAD state to recovery.
//!
//! When NHM declares a node DEAD:
//! 1. Write DeclareNodeFailed to Raft (with affected rooms list)
//! 2. Notify Room Manager → trigger ICE restart for all affected peers
//! 3. Target: all ICE restart signals sent within 3 seconds
//!
//! See `docs/control-plane/room-manager.md § Failure Recovery`.

// TODO: Implement failure declaration workflow
// TODO: Implement ICE restart batch signaling (parallel per room)
// TODO: Implement failure metrics tracking
