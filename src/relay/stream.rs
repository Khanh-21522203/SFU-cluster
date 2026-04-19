//! Per-SSRC relay stream lifecycle.
//!
//! Each relay stream is a bidirectional QUIC stream carrying a single
//! publisher's SSRC. The stream lifecycle is:
//!
//! Opening → Active → Draining → Closed
//!                  → Stalled → Failed
//!
//! See `docs/data-plane/relay.md § Stream Lifecycle`.

/// Auto-close deadline: streams not renewed within this period are expired.
pub const AUTO_CLOSE_DEADLINE_SECS: u64 = 20;

/// Drain window: wait this long after RELAY_FIN before closing the stream.
pub const DRAIN_WINDOW_MS: u64 = 500;

// TODO: Implement stream forwarding loop:
//   1. Read RelayPacketHeader from QUIC stream
//   2. Read payload (payload_length bytes)
//   3. Inject into local forwarding engine (SRTP-encrypted)
//   4. Loop until RELAY_FIN or stream error

// TODO: Implement stream auto-close timer:
//   - Reset on each renew_relay_streams() call
//   - If not renewed within AUTO_CLOSE_DEADLINE_SECS, close stream

// TODO: Implement stream metrics:
//   - Packets relayed per stream
//   - Bytes relayed per stream
//   - Stream lifetime duration
