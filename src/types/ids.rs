//! Strongly-typed identifiers for all domain entities.
//!
//! Using newtypes prevents accidental misuse (e.g., passing a `PeerId`
//! where a `NodeId` is expected).

use serde::{Serialize, Deserialize};
use std::fmt;

/// Globally unique room identifier (caller-provided at `CreateRoom`).
#[derive(Debug, Clone, Hash, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
pub struct RoomId(pub String);

/// Unique peer (participant) identifier within the cluster.
#[derive(Debug, Clone, Hash, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
pub struct PeerId(pub String);

/// Unique SFU node identifier (set in config `[node].node_id`).
#[derive(Debug, Clone, Hash, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
pub struct NodeId(pub String);

/// Unique track identifier (typically `{peer_id}/{track_index}`).
#[derive(Debug, Clone, Hash, Eq, PartialEq, Serialize, Deserialize)]
pub struct TrackId(pub String);

/// Index into the SRTP session pool on an SFU node.
/// Maps to a specific subscriber's encrypt/decrypt context.
#[derive(Debug, Clone, Copy, Hash, Eq, PartialEq, Serialize, Deserialize)]
pub struct TransportKey(pub u32);

// --- Display implementations ---

impl fmt::Display for RoomId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl fmt::Display for PeerId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl fmt::Display for NodeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl fmt::Display for TrackId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

// TODO: Consider using compact representations (Uuid, u64) for high-frequency IDs
