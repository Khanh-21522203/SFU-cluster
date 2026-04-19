//! Backpressure state machine for relay streams.
//!
//! Each relay stream tracks its backpressure state:
//!
//! ```text
//! Active → Stalled (QUIC send buffer full > 500 ms)
//!        → Failed  (stalled > 2 s or QUIC stream error)
//! ```
//!
//! See `docs/data-plane/relay.md § Backpressure`.

use std::time::{Duration, Instant};

/// Stall threshold: if send buffer is full for this long, mark as Stalled.
pub const STALL_THRESHOLD: Duration = Duration::from_millis(500);

/// Failure threshold: if stalled for this long, mark as Failed.
pub const FAILURE_THRESHOLD: Duration = Duration::from_secs(2);

/// Backpressure state for a single relay stream.
#[derive(Debug)]
pub struct BackpressureTracker {
    stall_started_at: Option<Instant>,
    state:            BackpressureState,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum BackpressureState {
    Normal,
    Stalled,
    Failed,
}

impl BackpressureTracker {
    pub fn new() -> Self {
        Self { stall_started_at: None, state: BackpressureState::Normal }
    }

    /// Called when a send attempt blocks (QUIC flow control).
    pub fn record_block(&mut self) {
        if self.stall_started_at.is_none() {
            self.stall_started_at = Some(Instant::now());
        }
    }

    /// Called when a send succeeds (buffer drained).
    pub fn record_success(&mut self) {
        self.stall_started_at = None;
        self.state = BackpressureState::Normal;
    }

    /// Evaluate current state based on elapsed time since stall started.
    pub fn evaluate(&mut self) -> BackpressureState {
        if let Some(started) = self.stall_started_at {
            let elapsed = started.elapsed();
            if elapsed >= FAILURE_THRESHOLD {
                self.state = BackpressureState::Failed;
            } else if elapsed >= STALL_THRESHOLD {
                self.state = BackpressureState::Stalled;
            }
        }
        self.state
    }
}

impl Default for BackpressureTracker {
    fn default() -> Self {
        Self::new()
    }
}
