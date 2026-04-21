//! Simulcast layer gating.
//!
//! Drops RTP packets that exceed the subscriber's configured maximum
//! spatial or temporal layer, enabling bandwidth adaptation without
//! re-encoding.
//!
//! # Layer Population
//!
//! `should_forward` reads `packet.spatial_layer` and `packet.temporal_layer`
//! which are populated by the pipeline's RTP header extension parser
//! (`pipeline::parse_rtp_extensions`):
//!
//! | Codec       | Layer source                                          |
//! |-------------|-------------------------------------------------------|
//! | VP8 / H.264 | RID header extension (RFC 8851) → `rid_to_spatial_layer` |
//! | VP9         | Payload descriptor (T/S fields) → `parse_vp9_layers`    |
//! | AV1         | Dependency Descriptor extension (TODO)                  |
//!
//! See `docs/data-plane/forwarding.md § Simulcast Gate`.

use crate::forwarding::router::RtpPacket;
use crate::types::LayerConfig;

/// Returns `true` if this packet should be forwarded to the subscriber.
///
/// A packet is gated (dropped) if its spatial **or** temporal layer index
/// exceeds the subscriber's `LayerConfig`.  Both fields are 0-indexed:
/// 0 = lowest quality, 2 = highest.
///
/// Called inline on the hot path — must not allocate or block.
#[inline]
pub fn should_forward(packet: &RtpPacket, config: &LayerConfig) -> bool {
    packet.spatial_layer  <= config.spatial
        && packet.temporal_layer <= config.temporal
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::forwarding::router::RtpPacket;
    use crate::types::LayerConfig;
    use bytes::Bytes;

    fn pkt(spatial: u8, temporal: u8) -> RtpPacket {
        RtpPacket {
            ssrc: 1, sequence: 1, timestamp: 0,
            payload_type: 96, marker: false,
            payload: Bytes::new(),
            spatial_layer: spatial,
            temporal_layer: temporal,
            twcc_seq: None,
        }
    }

    #[test]
    fn forward_when_within_config() {
        let config = LayerConfig { spatial: 2, temporal: 2 };
        assert!(should_forward(&pkt(0, 0), &config));
        assert!(should_forward(&pkt(2, 2), &config));
    }

    #[test]
    fn drop_when_spatial_exceeds_config() {
        let config = LayerConfig { spatial: 1, temporal: 2 };
        assert!(!should_forward(&pkt(2, 0), &config));
    }

    #[test]
    fn drop_when_temporal_exceeds_config() {
        let config = LayerConfig { spatial: 2, temporal: 0 };
        assert!(!should_forward(&pkt(0, 1), &config));
    }

    #[test]
    fn forward_at_exact_boundary() {
        let config = LayerConfig { spatial: 1, temporal: 1 };
        assert!(should_forward(&pkt(1, 1), &config));
    }
}
