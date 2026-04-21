//! RTP header extension parsing.
//!
//! Supports one-byte (RFC 5285 §4.2) and two-byte (RFC 5285 §4.3) header
//! extension formats, plus codec-level payload parsing for VP9 scalability
//! structures.
//!
//! # Extension ID mapping
//!
//! The mapping from extension ID to semantic meaning is negotiated in SDP
//! (`a=extmap` lines).  The forwarding engine does not parse SDP; callers
//! supply the extmap IDs from their signaling context.
//!
//! Well-known defaults (used when SDP parsing is not yet wired):
//! * `TWCC_DEFAULT_ID   = 3`  — transport-wide-cc-02
//! * `RID_DEFAULT_ID    = 10` — RTP stream ID (RFC 8851)
//!
//! See `docs/data-plane/forwarding.md § Simulcast Layer Gating`.

use bytes::Bytes;
use std::collections::HashMap;

// ---------------------------------------------------------------------------
// Well-known default extmap IDs (override via config when SDP is wired)
// ---------------------------------------------------------------------------

/// Default extmap ID for transport-wide congestion control (TWCC).
pub const TWCC_DEFAULT_ID: u8 = 3;
/// Default extmap ID for RID (simulcast restriction identifier, RFC 8851).
pub const RID_DEFAULT_ID:  u8 = 10;
/// Default extmap ID for MID (media stream identifier, RFC 8843).
pub const MID_DEFAULT_ID:  u8 = 1;

// ---------------------------------------------------------------------------
// Extension map
// ---------------------------------------------------------------------------

const ONE_BYTE_COOKIE: u16 = 0xBEDE;
const TWO_BYTE_MASK:   u16 = 0xFFF0;
const TWO_BYTE_COOKIE: u16 = 0x1000;

/// Parsed RTP header extensions, indexed by extmap ID.
///
/// Values are the raw extension bytes (excluding ID/length fields).
#[derive(Debug, Default, Clone)]
pub struct RtpExtensionMap {
    inner: HashMap<u8, Bytes>,
}

impl RtpExtensionMap {
    pub fn empty() -> Self {
        Self { inner: HashMap::new() }
    }

    /// Look up the raw bytes for an extension by extmap ID.
    pub fn get(&self, id: u8) -> Option<&Bytes> {
        self.inner.get(&id)
    }

    /// Extract the transport-wide sequence number from extension `id`.
    ///
    /// Expects a 2-byte payload per
    /// `draft-holmer-rmcat-transport-wide-cc-extensions`.
    pub fn twcc_seq(&self, id: u8) -> Option<u16> {
        let data = self.inner.get(&id)?;
        if data.len() < 2 { return None; }
        Some(u16::from_be_bytes([data[0], data[1]]))
    }

    /// Extract the RID string from extension `id` (RFC 8851).
    ///
    /// The RID value is a UTF-8 string identifying the simulcast layer
    /// (e.g. "h", "m", "l" / "0", "1", "2").
    pub fn rid<'a>(&'a self, id: u8) -> Option<&'a str> {
        let data = self.inner.get(&id)?;
        std::str::from_utf8(data).ok()
    }

    /// True if no extensions were parsed.
    pub fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }
}

// ---------------------------------------------------------------------------
// Header extension parser
// ---------------------------------------------------------------------------

/// Parse RTP header extensions from the 4-byte extension header onward.
///
/// `ext_data` must begin at the `defined_by_profile` (cookie) field —
/// i.e. starting with the 2-byte cookie, then 2-byte word-count, then
/// the extension payload.
///
/// Returns an empty map on any parse error; extensions are best-effort.
pub fn parse_extensions(ext_data: &[u8]) -> RtpExtensionMap {
    if ext_data.len() < 4 {
        return RtpExtensionMap::empty();
    }

    let cookie     = u16::from_be_bytes([ext_data[0], ext_data[1]]);
    let word_count = u16::from_be_bytes([ext_data[2], ext_data[3]]) as usize;
    let body       = &ext_data[4..];
    let byte_count = word_count * 4;

    if body.len() < byte_count {
        return RtpExtensionMap::empty();
    }
    let body = &body[..byte_count];

    if cookie == ONE_BYTE_COOKIE {
        parse_one_byte(body)
    } else if (cookie & TWO_BYTE_MASK) == TWO_BYTE_COOKIE {
        parse_two_byte(body)
    } else {
        RtpExtensionMap::empty()
    }
}

/// One-byte header extension format (RFC 5285 §4.2).
///
/// Each element: `[IDL]` where upper nibble=id (1–14), lower nibble=len-1,
/// followed by `len` data bytes.  ID=0x00 is padding (skip); 0xFF is end.
fn parse_one_byte(data: &[u8]) -> RtpExtensionMap {
    let mut map = RtpExtensionMap::empty();
    let mut i   = 0;

    while i < data.len() {
        let byte = data[i];
        i += 1;

        if byte == 0x00 { continue; }   // padding
        if byte == 0xFF { break; }       // end marker

        let id  = (byte >> 4) & 0x0F;
        let len = ((byte & 0x0F) as usize) + 1;

        if id == 0 || id == 15 { break; } // reserved

        if i + len > data.len() { break; }

        map.inner.insert(id, Bytes::copy_from_slice(&data[i..i + len]));
        i += len;
    }

    map
}

/// Two-byte header extension format (RFC 5285 §4.3).
///
/// Each element: `[ID:u8]` `[LEN:u8]` `[data × LEN]`.  ID=0 is padding.
fn parse_two_byte(data: &[u8]) -> RtpExtensionMap {
    let mut map = RtpExtensionMap::empty();
    let mut i   = 0;

    while i < data.len() {
        let id = data[i];
        i += 1;

        if id == 0 { continue; }         // padding

        if i >= data.len() { break; }
        let len = data[i] as usize;
        i += 1;

        if len == 0 { continue; }
        if i + len > data.len() { break; }

        map.inner.insert(id, Bytes::copy_from_slice(&data[i..i + len]));
        i += len;
    }

    map
}

// ---------------------------------------------------------------------------
// Codec-specific payload parsers
// ---------------------------------------------------------------------------

/// Parse a VP9 payload descriptor to extract spatial and temporal layer IDs.
///
/// Returns `Some((spatial, temporal))` clamped to [0,2], or `None` if the
/// layer indices are absent or the payload is too short.
///
/// Descriptor byte 0 layout:
/// ```text
/// +-+-+-+-+-+-+-+-+
/// |I|P|L|F|B|E|V|Z|
/// +-+-+-+-+-+-+-+-+
/// I: PictureID present
/// L: Layer indices present  ← required for this function
/// ```
///
/// Layer indices byte (when L=1):
/// ```text
/// +-+-+-+-+-+-+-+-+
/// |T (3)|U|S (3)|D|
/// +-+-+-+-+-+-+-+-+
/// T: temporal layer (high 3 bits)
/// S: spatial layer  (mid 3 bits)
/// ```
pub fn parse_vp9_layers(payload: &[u8]) -> Option<(u8, u8)> {
    if payload.is_empty() { return None; }

    let byte0        = payload[0];
    let has_pic_id   = (byte0 & 0x80) != 0; // I bit
    let has_layers   = (byte0 & 0x20) != 0; // L bit

    if !has_layers { return None; }

    let mut off = 1;

    // Skip PictureID (1 or 2 bytes depending on M bit).
    if has_pic_id {
        if off >= payload.len() { return None; }
        let m_bit = (payload[off] & 0x80) != 0;
        off += if m_bit { 2 } else { 1 };
    }

    if off >= payload.len() { return None; }

    let layer_byte = payload[off];
    let temporal   = ((layer_byte >> 5) & 0x07).min(2);
    let spatial    = ((layer_byte >> 1) & 0x07).min(2);

    Some((spatial, temporal))
}

/// Map a VP8 / H.264 simulcast RID string to a spatial layer index (0–2).
///
/// Canonical mapping:
/// * `"l"` / `"low"`  / `"0"` → 0
/// * `"m"` / `"mid"`  / `"1"` → 1
/// * `"h"` / `"high"` / `"2"` → 2
///
/// Returns `None` for unrecognised RID values.
pub fn rid_to_spatial_layer(rid: &str) -> Option<u8> {
    match rid.trim() {
        "0" | "l" | "low"  => Some(0),
        "1" | "m" | "mid"  => Some(1),
        "2" | "h" | "high" => Some(2),
        _                   => None,
    }
}

// ---------------------------------------------------------------------------
// Unit tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    // Build a minimal one-byte extension block with a single extension.
    fn one_byte_block(id: u8, payload: &[u8]) -> Vec<u8> {
        assert!(id >= 1 && id <= 14 && !payload.is_empty());
        let len_minus_1 = (payload.len() - 1) as u8;
        let mut buf = vec![];
        buf.extend_from_slice(&ONE_BYTE_COOKIE.to_be_bytes());
        let total  = 1 + payload.len();
        let words  = (total + 3) / 4;
        buf.extend_from_slice(&(words as u16).to_be_bytes());
        buf.push((id << 4) | len_minus_1);
        buf.extend_from_slice(payload);
        while buf.len() % 4 != 0 { buf.push(0); }
        buf
    }

    #[test]
    fn parse_one_byte_twcc_seq() {
        let block = one_byte_block(TWCC_DEFAULT_ID, &[0x00, 0x64]); // seq=100
        let map   = parse_extensions(&block);
        assert_eq!(map.twcc_seq(TWCC_DEFAULT_ID), Some(100));
    }

    #[test]
    fn parse_one_byte_rid_high() {
        let block = one_byte_block(RID_DEFAULT_ID, b"h");
        let map   = parse_extensions(&block);
        assert_eq!(map.rid(RID_DEFAULT_ID), Some("h"));
    }

    #[test]
    fn unknown_id_returns_none() {
        let block = one_byte_block(5, &[0xFF]);
        let map   = parse_extensions(&block);
        assert!(map.twcc_seq(TWCC_DEFAULT_ID).is_none());
    }

    #[test]
    fn empty_data_returns_empty_map() {
        assert!(parse_extensions(&[]).is_empty());
    }

    #[test]
    fn rid_spatial_layer_mapping() {
        assert_eq!(rid_to_spatial_layer("l"),    Some(0));
        assert_eq!(rid_to_spatial_layer("m"),    Some(1));
        assert_eq!(rid_to_spatial_layer("h"),    Some(2));
        assert_eq!(rid_to_spatial_layer("0"),    Some(0));
        assert_eq!(rid_to_spatial_layer("1"),    Some(1));
        assert_eq!(rid_to_spatial_layer("2"),    Some(2));
        assert_eq!(rid_to_spatial_layer("high"), Some(2));
        assert_eq!(rid_to_spatial_layer("low"),  Some(0));
        assert_eq!(rid_to_spatial_layer("x"),    None);
    }

    #[test]
    fn vp9_layers_with_l_bit() {
        // Byte0: L=1 → 0x20
        // Layer: T=1 U=0 S=2 D=0 TL0=0 → 0b001_0_010_0 = 0x24
        let payload = [0x20u8, 0x24];
        let (s, t) = parse_vp9_layers(&payload).expect("should parse");
        assert_eq!(s, 2);
        assert_eq!(t, 1);
    }

    #[test]
    fn vp9_no_l_bit_returns_none() {
        // L=0
        assert!(parse_vp9_layers(&[0x00]).is_none());
    }

    #[test]
    fn vp9_with_picture_id_m0() {
        // I=1, L=1 → byte0=0xA0; PictureID M=0 → 1 byte; layer byte
        // T=0 S=1 → 0b000_0_001_0 = 0x02
        let payload = [0xA0u8, 0x01, 0x02];
        let (s, t) = parse_vp9_layers(&payload).expect("should parse");
        // 0x02 = 0b00000010: T=bits[7:5]=0, S=bits[3:1]=0b001=1, D=bit[0]=0
        assert_eq!(s, 1, "spatial layer from bits[3:1] of 0x02");
        assert_eq!(t, 0, "temporal layer from bits[7:5] of 0x02");
    }

    #[test]
    fn two_byte_extension() {
        let mut buf = vec![];
        # [allow(clippy::unusual_byte_groupings)]
        buf.extend_from_slice(&0x1000u16.to_be_bytes()); // two-byte cookie
        buf.extend_from_slice(&1u16.to_be_bytes());       // 1 word
        buf.push(3);                                       // ID=3
        buf.push(2);                                       // len=2
        buf.push(0x01); buf.push(0x02);                   // payload
        let map = parse_extensions(&buf);
        let data = map.get(3).expect("id 3 must be present");
        assert_eq!(&data[..], &[0x01, 0x02]);
    }
}
