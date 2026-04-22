//! JWT / HMAC-SHA256 authentication for the Signal Gateway.
//!
//! Validates HS256 JWTs using the `hmac` + `sha2` crates (already in Cargo.toml).
//! No external JWT library is required.
//!
//! # Token format
//!
//! Standard JWT:  `base64url(header) . base64url(payload) . base64url(sig)`
//!
//! Expected payload fields:
//! ```json
//! { "sub": "peer-id", "room": "room-id-or-null", "exp": 1234567890 }
//! ```
//!
//! If `jwt_secret` is empty (dev mode), the signature is **not** verified and a
//! `WARN` is logged. Expiry is always checked.

use crate::types::{PeerId, RoomId, SfuError, SfuResult};
use hmac::{Hmac, Mac};
use sha2::Sha256;

type HmacSha256 = Hmac<Sha256>;

// ---------------------------------------------------------------------------
// Public types
// ---------------------------------------------------------------------------

/// Claims extracted from a validated JWT.
#[derive(Debug, Clone)]
pub struct AuthToken {
    /// The authenticated peer identity (`"sub"` claim).
    pub peer_id: PeerId,
    /// Optional room scope (`"room"` claim). `None` = any room allowed.
    pub room_id: Option<RoomId>,
    /// Expiry as Unix epoch seconds.
    pub exp: i64,
}

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------

/// Validate a JWT and return its claims.
///
/// - If `secret` is empty, signature verification is **skipped** and a warning
///   is logged (development mode).
/// - Expiry is always enforced (30 s clock-skew tolerance).
///
/// Returns `SfuError::AuthError` on any validation failure.
pub fn validate_jwt(token: &str, secret: &[u8]) -> SfuResult<AuthToken> {
    let parts: Vec<&str> = token.split('.').collect();
    if parts.len() != 3 {
        return Err(SfuError::AuthError("JWT must have 3 parts".into()));
    }
    let (header_b64, payload_b64, sig_b64) = (parts[0], parts[1], parts[2]);

    // ── Signature verification ────────────────────────────────────────────────
    if secret.is_empty() {
        tracing::warn!(
            "gateway.auth: no JWT secret configured — skipping signature check (dev mode)"
        );
    } else {
        let signing_input = format!("{header_b64}.{payload_b64}");
        let expected_sig = base64url_decode(sig_b64)?;

        let mut mac = HmacSha256::new_from_slice(secret)
            .map_err(|e| SfuError::AuthError(format!("HMAC key error: {e}")))?;
        mac.update(signing_input.as_bytes());

        mac.verify_slice(&expected_sig)
            .map_err(|_| SfuError::AuthError("JWT signature invalid".into()))?;
    }

    // ── Payload decoding ─────────────────────────────────────────────────────
    let payload_bytes = base64url_decode(payload_b64)?;
    let payload: serde_json::Value = serde_json::from_slice(&payload_bytes)
        .map_err(|e| SfuError::AuthError(format!("JWT payload JSON error: {e}")))?;

    let peer_id = payload["sub"]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| SfuError::AuthError("JWT missing 'sub' claim".into()))?;

    let room_id = payload["room"].as_str().map(|r| RoomId(r.to_string()));

    let exp = payload["exp"]
        .as_i64()
        .ok_or_else(|| SfuError::AuthError("JWT missing 'exp' claim".into()))?;

    // ── Expiry check (30 s clock-skew tolerance) ─────────────────────────────
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64;

    if exp < now - 30 {
        return Err(SfuError::AuthError(format!(
            "JWT expired (exp={exp}, now={now})"
        )));
    }

    Ok(AuthToken {
        peer_id: PeerId(peer_id.to_string()),
        room_id,
        exp,
    })
}

// ---------------------------------------------------------------------------
// Internal: minimal base64url decoder (no external dependency)
// ---------------------------------------------------------------------------

/// Decode a base64url-encoded string (no padding required).
fn base64url_decode(input: &str) -> SfuResult<Vec<u8>> {
    // Convert base64url alphabet to standard base64.
    let std_b64: String = input
        .chars()
        .map(|c| match c {
            '-' => '+',
            '_' => '/',
            c => c,
        })
        .collect();

    // Add PKCS#7 padding so length is a multiple of 4.
    let pad = (4 - std_b64.len() % 4) % 4;
    let padded = format!("{}{}", std_b64, "=".repeat(pad));

    base64_decode_std(&padded)
}

/// Decode standard (RFC 4648 §4) base64 with padding.
fn base64_decode_std(input: &str) -> SfuResult<Vec<u8>> {
    let bytes = input.as_bytes();
    if bytes.len() % 4 != 0 {
        return Err(SfuError::AuthError("base64: length not a multiple of 4".into()));
    }

    let mut out = Vec::with_capacity(bytes.len() / 4 * 3);

    for chunk in bytes.chunks(4) {
        let a = b64_val(chunk[0])?;
        let b = b64_val(chunk[1])?;
        let c = b64_val(chunk[2])?;
        let d = b64_val(chunk[3])?;

        let n = (a as u32) << 18 | (b as u32) << 12 | (c as u32) << 6 | (d as u32);

        out.push((n >> 16) as u8);
        if chunk[2] != b'=' {
            out.push((n >> 8) as u8);
        }
        if chunk[3] != b'=' {
            out.push(n as u8);
        }
    }

    Ok(out)
}

fn b64_val(c: u8) -> SfuResult<u8> {
    Ok(match c {
        b'A'..=b'Z' => c - b'A',
        b'a'..=b'z' => c - b'a' + 26,
        b'0'..=b'9' => c - b'0' + 52,
        b'+' => 62,
        b'/' => 63,
        b'=' => 0,
        _ => return Err(SfuError::AuthError(format!("invalid base64 char: 0x{c:02x}"))),
    })
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    /// Build a minimal HS256 JWT for testing.
    fn make_jwt(payload_json: &str, secret: &[u8]) -> String {
        let header  = base64url_encode(b"{\"alg\":\"HS256\",\"typ\":\"JWT\"}");
        let payload = base64url_encode(payload_json.as_bytes());
        let signing_input = format!("{header}.{payload}");

        let mut mac = HmacSha256::new_from_slice(secret).unwrap();
        mac.update(signing_input.as_bytes());
        let sig = mac.finalize().into_bytes();
        let sig_b64 = base64url_encode(&sig);

        format!("{signing_input}.{sig_b64}")
    }

    /// Minimal base64url encoder for test helper (not used in production).
    fn base64url_encode(data: &[u8]) -> String {
        const CHARS: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        let mut out = String::new();
        for chunk in data.chunks(3) {
            let b0 = chunk[0] as u32;
            let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
            let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
            let n = (b0 << 16) | (b1 << 8) | b2;
            out.push(CHARS[((n >> 18) & 0x3F) as usize] as char);
            out.push(CHARS[((n >> 12) & 0x3F) as usize] as char);
            out.push(if chunk.len() > 1 { CHARS[((n >> 6) & 0x3F) as usize] as char } else { '=' });
            out.push(if chunk.len() > 2 { CHARS[(n & 0x3F) as usize] as char } else { '=' });
        }
        // Convert to base64url (no padding).
        out.trim_end_matches('=')
            .replace('+', "-")
            .replace('/', "_")
    }

    fn far_future_exp() -> i64 {
        (std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() + 3600) as i64
    }

    #[test]
    fn valid_jwt_with_secret() {
        let secret = b"test-secret";
        let exp = far_future_exp();
        let payload = format!(r#"{{"sub":"peer-1","room":"room-1","exp":{exp}}}"#);
        let token = make_jwt(&payload, secret);

        let claims = validate_jwt(&token, secret).unwrap();
        assert_eq!(claims.peer_id, PeerId("peer-1".into()));
        assert_eq!(claims.room_id, Some(RoomId("room-1".into())));
    }

    #[test]
    fn expired_jwt_is_rejected() {
        let secret = b"test-secret";
        let exp = 1_000_000_i64; // far in the past
        let payload = format!(r#"{{"sub":"peer-1","exp":{exp}}}"#);
        let token = make_jwt(&payload, secret);

        let result = validate_jwt(&token, secret);
        assert!(matches!(result, Err(SfuError::AuthError(_))));
    }

    #[test]
    fn wrong_signature_is_rejected() {
        let secret = b"correct-secret";
        let exp = far_future_exp();
        let payload = format!(r#"{{"sub":"peer-1","exp":{exp}}}"#);
        let token = make_jwt(&payload, secret);

        let result = validate_jwt(&token, b"wrong-secret");
        assert!(matches!(result, Err(SfuError::AuthError(_))));
    }

    #[test]
    fn bypass_when_no_secret() {
        let exp = far_future_exp();
        let payload = format!(r#"{{"sub":"peer-x","exp":{exp}}}"#);
        let token = make_jwt(&payload, b"any-secret");

        // Empty secret → bypass (no panic, just skip sig check).
        let claims = validate_jwt(&token, b"").unwrap();
        assert_eq!(claims.peer_id, PeerId("peer-x".into()));
    }
}
