//! Simulcast layer gating.
//!
//! Drops RTP packets that exceed the subscriber's configured maximum
//! spatial or temporal layer. This enables bandwidth adaptation without
//! re-encoding.
//!
//! See `docs/data-plane/forwarding.md § Simulcast Gate`.

use crate::forwarding::router::RtpPacket;
use crate::types::LayerConfig;

/// Check whether an RTP packet should be forwarded based on the
/// subscriber's simulcast layer configuration.
///
/// Packets with spatial or temporal layer exceeding the config are dropped.
/// Called inline on the hot path — must be branch-predictor friendly.
#[inline]
pub fn should_forward(packet: &RtpPacket, config: &LayerConfig) -> bool {
    packet.spatial_layer  <= config.spatial
        && packet.temporal_layer <= config.temporal
}

// TODO: Implement layer identification per codec:
//   VP8:  RID header extension (RFC 8851) or SSRC grouping
//   VP9:  Payload descriptor (SS, TL0PICIDX fields)
//   AV1:  Dependency Descriptor extension (W3C)
//   H.264: RID header extension
//
// TODO: Implement temporal layer filtering for VP9/AV1
//   - VP9: Drop frames where TID > config.temporal
//   - AV1: Use scalability structure to identify droppable frames
