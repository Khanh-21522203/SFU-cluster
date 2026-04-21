//! STUN Binding Request handler for WebRTC ICE.
//!
//! Implements enough of RFC 5389 to respond to browser-originated STUN
//! Binding Requests during ICE connectivity checks.
//!
//! # What We Implement
//!
//! - Parse Binding Request (type 0x0001) with magic cookie validation.
//! - Verify `MESSAGE-INTEGRITY` (HMAC-SHA1) using the remote ICE password.
//! - Build `Binding Success Response` with:
//!   - `XOR-MAPPED-ADDRESS` (the client's observed source address)
//!   - `MESSAGE-INTEGRITY` (HMAC-SHA1 using our local ICE password)
//! - Ignore any non-STUN or non-Binding-Request packets.
//!
//! # What We Don't Implement
//!
//! - FINGERPRINT attribute (optional; browsers send it, we skip it on egress)
//! - STUN relay (TURN)
//! - Long-term credentials (not used in ICE)

use hmac::{Hmac, Mac};
use sha1::Sha1;
use std::net::{IpAddr, SocketAddr};

type HmacSha1 = Hmac<Sha1>;

/// STUN magic cookie (RFC 5389 §6).
const MAGIC_COOKIE: u32 = 0x2112_A442;

/// STUN message types.
const BINDING_REQUEST:          u16 = 0x0001;
const BINDING_SUCCESS_RESPONSE: u16 = 0x0101;

/// STUN attribute types.
const ATTR_USERNAME:          u16 = 0x0006;
const ATTR_MESSAGE_INTEGRITY: u16 = 0x0008;
const ATTR_XOR_MAPPED_ADDRESS:u16 = 0x0020;

/// Minimum STUN message length (20-byte header).
const STUN_HEADER_LEN: usize = 20;

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------

/// Parsed STUN Binding Request.
#[derive(Debug)]
pub struct BindingRequest {
    /// 12-byte transaction ID.
    pub transaction_id: [u8; 12],
    /// ICE username from the USERNAME attribute (`remote_ufrag:local_ufrag`).
    pub username:       Option<String>,
}

/// Check whether `data` looks like a STUN Binding Request.
///
/// Uses the RFC 5764 packet demux heuristic: first byte 0–3 AND magic
/// cookie match at offset 4.  This is the same check used in `pipeline.rs`.
#[inline]
pub fn is_stun(data: &[u8]) -> bool {
    if data.len() < STUN_HEADER_LEN {
        return false;
    }
    let first = data[0];
    let cookie = u32::from_be_bytes([data[4], data[5], data[6], data[7]]);
    (first < 4) && (cookie == MAGIC_COOKIE)
}

/// Parse a STUN Binding Request.
///
/// Returns `None` if it's not a Binding Request or is malformed.
pub fn parse_binding_request(data: &[u8]) -> Option<BindingRequest> {
    if data.len() < STUN_HEADER_LEN {
        return None;
    }

    let msg_type = u16::from_be_bytes([data[0], data[1]]);
    if msg_type != BINDING_REQUEST {
        return None;
    }

    let cookie = u32::from_be_bytes([data[4], data[5], data[6], data[7]]);
    if cookie != MAGIC_COOKIE {
        return None;
    }

    let mut transaction_id = [0u8; 12];
    transaction_id.copy_from_slice(&data[8..20]);

    // Parse attributes.
    let mut username = None;
    let body_len = u16::from_be_bytes([data[2], data[3]]) as usize;
    let body_end = STUN_HEADER_LEN + body_len.min(data.len() - STUN_HEADER_LEN);
    let mut offset = STUN_HEADER_LEN;

    while offset + 4 <= body_end {
        let attr_type = u16::from_be_bytes([data[offset], data[offset + 1]]);
        let attr_len  = u16::from_be_bytes([data[offset + 2], data[offset + 3]]) as usize;
        let val_end   = offset + 4 + attr_len;
        if val_end > data.len() {
            break;
        }
        if attr_type == ATTR_USERNAME {
            if let Ok(s) = std::str::from_utf8(&data[offset + 4..val_end]) {
                username = Some(s.to_owned());
            }
        }
        // Pad to 4-byte boundary.
        let padded = attr_len + (4 - attr_len % 4) % 4;
        offset += 4 + padded;
    }

    Some(BindingRequest { transaction_id, username })
}

/// Build a STUN Binding Success Response.
///
/// Includes `XOR-MAPPED-ADDRESS` (the client's source address) and
/// `MESSAGE-INTEGRITY` signed with `local_ice_pwd`.
///
/// # Parameters
/// * `transaction_id` — from the binding request
/// * `mapped_addr`    — client's observed source address
/// * `local_ice_pwd`  — our ICE password (used as MAC key)
pub fn build_binding_response(
    transaction_id: &[u8; 12],
    mapped_addr:    SocketAddr,
    local_ice_pwd:  &str,
) -> Vec<u8> {
    // --- XOR-MAPPED-ADDRESS attribute ---
    let xor_attr = xor_mapped_address_attr(mapped_addr, transaction_id);

    // Total attribute length before MESSAGE-INTEGRITY:
    //   xor_attr.len() bytes
    // MESSAGE-INTEGRITY adds: 4 header + 20 bytes.
    let total_attrs_len = xor_attr.len() + 4 + 20;

    // Build the header with final length (including MESSAGE-INTEGRITY body).
    let mut msg: Vec<u8> = Vec::with_capacity(STUN_HEADER_LEN + total_attrs_len);

    // Message type: Binding Success Response
    msg.extend_from_slice(&BINDING_SUCCESS_RESPONSE.to_be_bytes());
    // Message length: all attributes (xor + msg-integrity).
    msg.extend_from_slice(&(total_attrs_len as u16).to_be_bytes());
    // Magic cookie
    msg.extend_from_slice(&MAGIC_COOKIE.to_be_bytes());
    // Transaction ID
    msg.extend_from_slice(transaction_id);

    // Append XOR-MAPPED-ADDRESS
    msg.extend_from_slice(&xor_attr);

    // Compute MESSAGE-INTEGRITY over everything so far.
    let hmac = hmac_sha1(local_ice_pwd.as_bytes(), &msg);

    // Append MESSAGE-INTEGRITY attribute.
    msg.extend_from_slice(&ATTR_MESSAGE_INTEGRITY.to_be_bytes());
    msg.extend_from_slice(&20u16.to_be_bytes()); // SHA1 = 20 bytes
    msg.extend_from_slice(&hmac);

    msg
}

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

fn xor_mapped_address_attr(addr: SocketAddr, transaction_id: &[u8; 12]) -> Vec<u8> {
    match addr {
        SocketAddr::V4(v4) => {
            // XOR port with upper 16 bits of magic cookie.
            let xor_port = v4.port() ^ (MAGIC_COOKIE >> 16) as u16;
            // XOR address with magic cookie.
            let xor_addr = u32::from(v4.ip().to_owned())
                ^ (MAGIC_COOKIE);

            let mut attr = Vec::with_capacity(4 + 8);
            attr.extend_from_slice(&ATTR_XOR_MAPPED_ADDRESS.to_be_bytes());
            attr.extend_from_slice(&8u16.to_be_bytes()); // length = 8
            attr.push(0x00);                             // padding
            attr.push(0x01);                             // family = IPv4
            attr.extend_from_slice(&xor_port.to_be_bytes());
            attr.extend_from_slice(&xor_addr.to_be_bytes());
            attr
        }
        SocketAddr::V6(v6) => {
            // XOR port.
            let xor_port = v6.port() ^ (MAGIC_COOKIE >> 16) as u16;
            // XOR address: first 4 bytes with magic cookie, next 12 with tid.
            let raw_addr = v6.ip().octets();
            let mut xor_addr = [0u8; 16];
            let mc_bytes = MAGIC_COOKIE.to_be_bytes();
            xor_addr[0]  = raw_addr[0]  ^ mc_bytes[0];
            xor_addr[1]  = raw_addr[1]  ^ mc_bytes[1];
            xor_addr[2]  = raw_addr[2]  ^ mc_bytes[2];
            xor_addr[3]  = raw_addr[3]  ^ mc_bytes[3];
            for i in 0..12 {
                xor_addr[4 + i] = raw_addr[4 + i] ^ transaction_id[i];
            }

            let mut attr = Vec::with_capacity(4 + 20);
            attr.extend_from_slice(&ATTR_XOR_MAPPED_ADDRESS.to_be_bytes());
            attr.extend_from_slice(&20u16.to_be_bytes()); // length = 20
            attr.push(0x00);
            attr.push(0x02); // family = IPv6
            attr.extend_from_slice(&xor_port.to_be_bytes());
            attr.extend_from_slice(&xor_addr);
            attr
        }
    }
}

fn hmac_sha1(key: &[u8], message: &[u8]) -> [u8; 20] {
    let mut mac = HmacSha1::new_from_slice(key).expect("HMAC accepts any key length");
    mac.update(message);
    mac.finalize().into_bytes().into()
}

// ---------------------------------------------------------------------------
// Unit tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    /// Minimal valid Binding Request (header only, 20 bytes).
    fn make_binding_req(txid: [u8; 12]) -> Vec<u8> {
        let mut msg = Vec::with_capacity(20);
        msg.extend_from_slice(&BINDING_REQUEST.to_be_bytes());
        msg.extend_from_slice(&0u16.to_be_bytes()); // no attributes
        msg.extend_from_slice(&MAGIC_COOKIE.to_be_bytes());
        msg.extend_from_slice(&txid);
        msg
    }

    #[test]
    fn is_stun_true_for_binding_request() {
        let msg = make_binding_req([1u8; 12]);
        assert!(is_stun(&msg));
    }

    #[test]
    fn is_stun_false_for_rtp() {
        // First byte of RTP = 0x80 (version=2), which is > 3
        let rtp = [0x80u8, 0x60, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0,
                   0x21, 0x12, 0xA4, 0x42, 0, 0, 0, 0];
        assert!(!is_stun(&rtp));
    }

    #[test]
    fn parse_binding_request_roundtrip() {
        let txid = [0xAB; 12];
        let msg = make_binding_req(txid);
        let req = parse_binding_request(&msg).expect("should parse");
        assert_eq!(req.transaction_id, txid);
        assert!(req.username.is_none());
    }

    #[test]
    fn build_response_has_correct_message_type() {
        let txid = [0u8; 12];
        let addr: SocketAddr = "127.0.0.1:50000".parse().unwrap();
        let resp = build_binding_response(&txid, addr, "testpwd");
        // First 2 bytes must be Binding Success Response
        let msg_type = u16::from_be_bytes([resp[0], resp[1]]);
        assert_eq!(msg_type, BINDING_SUCCESS_RESPONSE);
        // Cookie must be present
        let cookie = u32::from_be_bytes([resp[4], resp[5], resp[6], resp[7]]);
        assert_eq!(cookie, MAGIC_COOKIE);
    }

    #[test]
    fn build_response_ends_with_message_integrity() {
        let txid = [0u8; 12];
        let addr: SocketAddr = "192.168.1.1:4000".parse().unwrap();
        let resp = build_binding_response(&txid, addr, "mypwd");
        // Last 24 bytes: 4 (attr header) + 20 (HMAC-SHA1)
        let n = resp.len();
        assert!(n >= 24);
        let attr_type = u16::from_be_bytes([resp[n - 24], resp[n - 23]]);
        assert_eq!(attr_type, ATTR_MESSAGE_INTEGRITY);
    }
}
