//! SRTP encryption/decryption session pool.
//!
//! Each subscriber has a dedicated SRTP context (keyed by `TransportKey`)
//! derived from the DTLS-SRTP key exchange.
//!
//! See `docs/data-plane/forwarding.md § SRTP`.

use crate::types::TransportKey;

/// Pool of SRTP encrypt/decrypt sessions, indexed by `TransportKey`.
///
/// Thread-safe: sessions are append-only (new sessions added on peer join,
/// removed on peer leave). The hot path only reads existing sessions.
pub struct SrtpSessionPool {
    // TODO: HashMap<TransportKey, SrtpSession> or Vec<Option<SrtpSession>>
    // TODO: Use ring crate for SRTP AES-128-CM-HMAC-SHA1-80
}

impl SrtpSessionPool {
    pub fn new(_max_sessions: u32) -> Self {
        Self {}
    }

    /// Encrypt an RTP payload using the subscriber's SRTP context.
    ///
    /// Called on the hot path — must not allocate (reuse output buffer).
    pub fn encrypt(&self, _transport_key: TransportKey, _rtp_payload: &[u8]) -> Vec<u8> {
        // TODO: Look up SRTP session by transport_key
        // TODO: Apply AES-128-CM encryption + HMAC-SHA1-80 auth tag
        // TODO: Return encrypted payload with auth tag appended
        todo!("Implement SRTP encrypt")
    }

    /// Decrypt an incoming SRTP packet using the publisher's SRTP context.
    ///
    /// Called on ingress, before the RTP router.
    pub fn decrypt(&self, _transport_key: TransportKey, _srtp_payload: &[u8]) -> Vec<u8> {
        // TODO: Look up SRTP session by transport_key
        // TODO: Verify HMAC-SHA1-80 auth tag
        // TODO: Decrypt AES-128-CM ciphertext
        // TODO: Return plaintext RTP payload
        todo!("Implement SRTP decrypt")
    }

    /// Register a new SRTP session from DTLS-SRTP key material.
    pub fn register_session(&self, _transport_key: TransportKey, _key_material: &[u8]) {
        // TODO: Derive SRTP encryption/auth keys from DTLS-SRTP key material
        // TODO: Initialize SRTP session with replay protection
        // TODO: Store in pool
        todo!("Implement register_session")
    }

    /// Remove an SRTP session (peer left or transport torn down).
    pub fn remove_session(&self, _transport_key: TransportKey) {
        // TODO: Remove and securely zeroize key material
        todo!("Implement remove_session")
    }
}
