//! Domain events emitted by the Room Manager and consumed by the Signal Gateway.
//!
//! Defined in `crate::types` (not `crate::gateway`) to avoid circular imports:
//! - `crate::control::room_manager` emits events → needs this type
//! - `crate::gateway` receives events → needs this type
//! Both modules depend on `crate::types`, which has no internal dependencies.

use crate::types::ids::{PeerId, RoomId, TrackId};
use tokio::sync::broadcast;

// ---------------------------------------------------------------------------
// Room event types
// ---------------------------------------------------------------------------

/// Events broadcast by the Room Manager to any subscriber (e.g., Signal Gateway).
///
/// Sent via `broadcast::Sender<RoomEvent>`. Receivers must handle
/// `RecvError::Lagged` by logging the skipped count and catching up via a
/// fresh state-store read.
#[derive(Debug, Clone)]
pub enum RoomEvent {
    /// A new participant successfully joined a room.
    ParticipantJoined {
        room_id:   RoomId,
        peer_id:   PeerId,
        /// Track IDs published by this peer (empty at join time; filled when
        /// the peer starts publishing). Gateway notifies other room members.
        track_ids: Vec<TrackId>,
    },

    /// A participant left a room (graceful leave or failure-recovery eviction).
    ParticipantLeft {
        room_id: RoomId,
        peer_id: PeerId,
    },

    /// The Room Manager requests an ICE restart for a peer.
    ///
    /// Triggered by node failure recovery or voluntary migration.
    /// The gateway must relay the target node and ICE restart credentials to
    /// the affected peer.
    IceRestartRequired {
        peer_id:        PeerId,
        target_node_id: String,
        ice_ufrag:      String,
        ice_pwd:        String,
        /// ICE candidates on the new SFU node (from the InitIce response).
        ice_candidates: Vec<String>,
    },
}

// ---------------------------------------------------------------------------
// Channel helpers
// ---------------------------------------------------------------------------

/// Default broadcast channel capacity for room events.
///
/// If a subscriber falls more than this many events behind, it receives
/// `RecvError::Lagged`. The subscriber should log the lag count and re-read
/// cluster state to catch up.
pub const ROOM_EVENT_CHANNEL_CAPACITY: usize = 1_024;

/// Create a new (sender, receiver) pair for the room event broadcast bus.
pub fn room_event_channel() -> (broadcast::Sender<RoomEvent>, broadcast::Receiver<RoomEvent>) {
    broadcast::channel(ROOM_EVENT_CHANNEL_CAPACITY)
}
