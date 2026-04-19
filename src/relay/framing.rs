//! Relay packet framing protocol.
//!
//! Each RTP packet relayed between SFU nodes is prefixed with a 12-byte
//! header identifying the stream and payload length.
//!
//! ```text
//! ┌──────────┬──────────┬──────────┬────────────────────┬───────────────┐
//! │ Version  │  Flags   │   SSRC   │   PayloadLength    │  PeerId       │
//! │  1 byte  │  1 byte  │  4 bytes │     4 bytes        │  2 bytes      │
//! └──────────┴──────────┴──────────┴────────────────────┴───────────────┘
//! ```
//!
//! See `docs/data-plane/relay.md § Packet Format`.

use bytes::{Buf, BufMut, Bytes, BytesMut};
use crate::types::SfuResult;

/// Relay protocol version.
pub const RELAY_PROTOCOL_VERSION: u8 = 0x01;

/// Header size in bytes.
pub const HEADER_SIZE: usize = 12;

/// Relay packet flags.
pub mod flags {
    /// Stream is shutting down. Drain remaining packets.
    pub const RELAY_FIN: u8 = 0b0000_0001;
    /// This packet contains a keyframe.
    pub const KEYFRAME:  u8 = 0b0000_0010;
}

/// 12-byte relay packet header.
#[derive(Debug, Clone)]
pub struct RelayPacketHeader {
    pub version:        u8,
    pub flags:          u8,
    pub ssrc:           u32,
    pub payload_length: u32,
    pub peer_id:        u16,
}

impl RelayPacketHeader {
    /// Encode the header into a byte buffer.
    pub fn encode(&self, buf: &mut BytesMut) {
        buf.put_u8(self.version);
        buf.put_u8(self.flags);
        buf.put_u32(self.ssrc);
        buf.put_u32(self.payload_length);
        buf.put_u16(self.peer_id);
    }

    /// Decode a header from a byte buffer.
    ///
    /// Returns an error if insufficient bytes or version mismatch.
    pub fn decode(buf: &mut impl Buf) -> SfuResult<Self> {
        if buf.remaining() < HEADER_SIZE {
            return Err(crate::types::SfuError::Internal(
                format!("relay header too short: {} < {}", buf.remaining(), HEADER_SIZE),
            ));
        }

        let version = buf.get_u8();
        if version != RELAY_PROTOCOL_VERSION {
            return Err(crate::types::SfuError::Internal(
                format!("unsupported relay version: {}", version),
            ));
        }

        Ok(Self {
            version,
            flags:          buf.get_u8(),
            ssrc:           buf.get_u32(),
            payload_length: buf.get_u32(),
            peer_id:        buf.get_u16(),
        })
    }

    /// Check if this packet signals stream shutdown.
    pub fn is_fin(&self) -> bool {
        self.flags & flags::RELAY_FIN != 0
    }

    /// Check if this packet contains a keyframe.
    pub fn is_keyframe(&self) -> bool {
        self.flags & flags::KEYFRAME != 0
    }
}

/// A complete relay packet: header + SRTP-encrypted RTP payload.
#[derive(Debug)]
pub struct RelayPacket {
    pub header:  RelayPacketHeader,
    pub payload: Bytes,
}

impl RelayPacket {
    /// Encode the full packet (header + payload) into a buffer.
    pub fn encode(&self, buf: &mut BytesMut) {
        self.header.encode(buf);
        buf.extend_from_slice(&self.payload);
    }

    /// Decode a full packet from a buffer.
    pub fn decode(buf: &mut impl Buf) -> SfuResult<Self> {
        let header = RelayPacketHeader::decode(buf)?;
        let payload_len = header.payload_length as usize;
        if buf.remaining() < payload_len {
            return Err(crate::types::SfuError::Internal(
                format!("relay payload too short: {} < {}", buf.remaining(), payload_len),
            ));
        }
        let payload = buf.copy_to_bytes(payload_len);
        Ok(Self { header, payload })
    }
}
