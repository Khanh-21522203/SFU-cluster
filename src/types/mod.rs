//! Core domain types, identifiers, enums, and error types.
//!
//! This module is the foundation of the entire codebase — every other module
//! imports from here. It contains NO business logic and has NO internal
//! dependencies on other modules.

pub mod ids;
pub mod enums;
pub mod domain;
pub mod error;
pub mod events;
pub mod ice;

// Re-export commonly used types for ergonomic imports.
pub use ids::*;
pub use enums::*;
pub use domain::*;
pub use error::*;
pub use events::{RoomEvent, room_event_channel, ROOM_EVENT_CHANNEL_CAPACITY};
pub use ice::*;
