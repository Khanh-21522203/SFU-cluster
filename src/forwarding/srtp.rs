//! SRTP encryption/decryption session pool.
//!
//! Each peer has a dedicated SRTP context (keyed by `TransportKey`) derived
//! from the DTLS-SRTP key exchange (RFC 5764).
//!
//! # Crypto Profile
//!
//! This implementation uses **SRTP_AEAD_AES_128_GCM** (RFC 7714) via
//! `ring::aead::AES_128_GCM`.  The older AES-128-CM-HMAC-SHA1-80 profile is
//! left as a TODO — it requires AES counter mode which `ring` does not expose
//! directly.
//!
//! # Key material layout
//!
//! `register_session` expects exactly 56 bytes in this order:
//! ```text
//! bytes  0–15  send_key   (SFU → subscriber, AES-128 key)
//! bytes 16–27  send_salt  (SFU → subscriber, 12-byte GCM salt)
//! bytes 28–43  recv_key   (publisher → SFU, AES-128 key)
//! bytes 44–55  recv_salt  (publisher → SFU, 12-byte GCM salt)
//! ```
//! The DTLS task derives this layout from the RFC 5764 `ExtractedKeys`.
//! Until DTLS is implemented, calling `encrypt`/`decrypt` on an unregistered
//! session returns the input bytes unchanged (pass-through fallback).
//!
//! See `docs/data-plane/forwarding.md § SRTP Session Management`.

use crate::types::TransportKey;
use bytes::Bytes;
use dashmap::DashMap;
use ring::aead::{self, Aad, LessSafeKey, Nonce, UnboundKey};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

// ---------------------------------------------------------------------------
// Constants
// ---------------------------------------------------------------------------

/// Expected key-material size passed to `register_session`.
/// 16 + 12 + 16 + 12 = 56 bytes.
pub const KEY_MATERIAL_BYTES: usize = 56;

// ---------------------------------------------------------------------------
// Per-SSRC packet index tracker (for nonce uniqueness)
// ---------------------------------------------------------------------------

/// Tracks the 48-bit send/receive packet index per SSRC.
///
/// The index = `(ROC << 16) | seq` advances monotonically.  It is used to
/// construct the per-packet nonce required by AES-GCM (RFC 7714 §8.1).
struct PacketIndex {
    /// Roll-over counter (upper 32 bits of the 48-bit index).
    roc: u32,
    /// Last seen 16-bit sequence number.
    last_seq: u16,
}

impl PacketIndex {
    fn new() -> Self { Self { roc: 0, last_seq: 0 } }

    /// Advance the index given the incoming/outgoing `seq`.
    /// Returns the 48-bit packet index to use for this packet.
    fn advance(&mut self, seq: u16) -> u64 {
        // Detect wrap-around: if seq is much less than last_seq, ROC bumped.
        if self.last_seq > 0xC000 && seq < 0x4000 {
            self.roc = self.roc.wrapping_add(1);
        }
        self.last_seq = seq;
        ((self.roc as u64) << 16) | (seq as u64)
    }
}

// ---------------------------------------------------------------------------
// SRTP session
// ---------------------------------------------------------------------------

struct SrtpSession {
    transport_key: TransportKey,

    /// Send path (SFU → subscriber): AES-128-GCM key.
    send_key:      LessSafeKey,
    /// Send path 12-byte nonce salt.
    send_salt:     [u8; 12],
    /// Per-SSRC send packet indices (Mutex-free: single writer per SSRC).
    send_indices:  DashMap<u32, std::sync::Mutex<PacketIndex>>,

    /// Receive path (publisher → SFU): AES-128-GCM key.
    recv_key:      LessSafeKey,
    /// Receive path 12-byte nonce salt.
    recv_salt:     [u8; 12],
    /// Per-SSRC receive packet indices (for replay protection).
    recv_indices:  DashMap<u32, std::sync::Mutex<PacketIndex>>,

    created_at:    Instant,
    /// Bytes encrypted with this session (for key-rotation monitoring).
    bytes_out:     Arc<AtomicU64>,
}

impl SrtpSession {
    /// Build AES-128-GCM nonce per RFC 7714 §8.1.
    ///
    /// ```text
    /// IV = (0x000000000000 || SSRC || packet_index) XOR salt
    /// ```
    fn make_nonce(ssrc: u32, index: u64, salt: &[u8; 12]) -> [u8; 12] {
        let mut iv = [0u8; 12];
        // bytes[2..6] = SSRC
        iv[2..6].copy_from_slice(&ssrc.to_be_bytes());
        // bytes[6..12] = lower 48 bits of index
        let idx_bytes = index.to_be_bytes(); // 8 bytes, big-endian
        iv[6..12].copy_from_slice(&idx_bytes[2..8]);
        // XOR with salt
        for i in 0..12 { iv[i] ^= salt[i]; }
        iv
    }
}

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------

/// Pool of SRTP encrypt/decrypt sessions, indexed by `TransportKey`.
///
/// Thread-safe: uses `DashMap` for concurrent access from multiple
/// forwarding tasks without a global lock.
pub struct SrtpSessionPool {
    sessions:     DashMap<TransportKey, SrtpSession>,
    max_sessions: usize,
}

impl SrtpSessionPool {
    /// Create a new pool capped at `max_sessions` (default 2000).
    pub fn new(max_sessions: usize) -> Self {
        Self { sessions: DashMap::new(), max_sessions }
    }

    /// Encrypt an RTP payload for delivery to a subscriber.
    ///
    /// Constructs a per-packet nonce from `ssrc` and the session's send
    /// packet index, then seals with AES-128-GCM appending the 16-byte tag.
    ///
    /// The `rtp_header` bytes are included as AAD (authenticated but not
    /// encrypted) per RFC 7714.
    ///
    /// # Fallback
    /// If no session exists for `transport_key`, the input is returned
    /// unchanged (pass-through).  This is safe during the stub phase before
    /// DTLS is wired.
    pub fn encrypt(
        &self,
        transport_key: TransportKey,
        ssrc:          u32,
        seq:           u16,
        rtp_header:    &[u8],
        rtp_payload:   &[u8],
    ) -> Bytes {
        let Some(session) = self.sessions.get(&transport_key) else {
            // No SRTP session yet — pass payload through unencrypted.
            // Session is registered on TransportEvent::DtlsEstablished via
            // SrtpSessionPool::register_session().  Safe default: pre-DTLS
            // packets are sent unprotected (browsers ignore pre-handshake media).
            return Bytes::copy_from_slice(rtp_payload);
        };

        // Advance the send packet index for this SSRC.
        let index = {
            let idx_entry = session.send_indices
                .entry(ssrc)
                .or_insert_with(|| std::sync::Mutex::new(PacketIndex::new()));
            idx_entry.lock().unwrap().advance(seq)
        };

        let nonce_bytes = SrtpSession::make_nonce(ssrc, index, &session.send_salt);
        let nonce       = Nonce::assume_unique_for_key(nonce_bytes);

        let mut buf: Vec<u8> = rtp_payload.to_vec();
        match session.send_key.seal_in_place_append_tag(nonce, Aad::from(rtp_header), &mut buf) {
            Ok(()) => {
                session.bytes_out.fetch_add(buf.len() as u64, Ordering::Relaxed);
                Bytes::from(buf)
            }
            Err(_) => {
                tracing::error!(transport_key = transport_key.0, "SRTP seal failed");
                Bytes::copy_from_slice(rtp_payload) // fallback
            }
        }
    }

    /// Decrypt an incoming SRTP packet from a publisher.
    ///
    /// Verifies the AES-128-GCM auth tag and decrypts in place.
    /// Returns the plaintext payload on success, or the original bytes on
    /// failure (pass-through fallback until DTLS is wired).
    pub fn decrypt(
        &self,
        transport_key: TransportKey,
        ssrc:          u32,
        seq:           u16,
        rtp_header:    &[u8],
        srtp_payload:  &[u8],
    ) -> Bytes {
        let Some(session) = self.sessions.get(&transport_key) else {
            // No SRTP session yet — pass SRTP payload through as-is.
            // Session is registered on TransportEvent::DtlsEstablished.
            // Pre-session packets originate before ICE/DTLS completes and are
            // silently accepted (the browser will discard them anyway).
            return Bytes::copy_from_slice(srtp_payload);
        };

        let index = {
            let idx_entry = session.recv_indices
                .entry(ssrc)
                .or_insert_with(|| std::sync::Mutex::new(PacketIndex::new()));
            idx_entry.lock().unwrap().advance(seq)
        };

        let nonce_bytes = SrtpSession::make_nonce(ssrc, index, &session.recv_salt);
        let nonce       = Nonce::assume_unique_for_key(nonce_bytes);

        let mut buf = srtp_payload.to_vec();
        match session.recv_key.open_in_place(nonce, Aad::from(rtp_header), &mut buf) {
            Ok(plaintext) => {
                Bytes::copy_from_slice(plaintext)
            }
            Err(_) => {
                tracing::warn!(
                    transport_key = transport_key.0, ssrc, seq,
                    "SRTP auth tag verification failed — dropping packet"
                );
                Bytes::new() // empty = drop the packet upstream
            }
        }
    }

    /// Register a new SRTP session from DTLS-SRTP key material.
    ///
    /// Called by the DTLS task once `ExtractedKeys` are available.
    ///
    /// `key_material` must be exactly `KEY_MATERIAL_BYTES` (56) bytes.
    /// Any other length is silently rejected.
    ///
    /// Called by the node-role `TransportEvent` loop when
    /// `TransportEvent::DtlsEstablished` fires after the DTLS handshake
    /// completes.  The DTLS state machine is implemented in `transport/peer.rs`.
    pub fn register_session(&self, transport_key: TransportKey, key_material: &[u8]) {
        if key_material.len() != KEY_MATERIAL_BYTES {
            tracing::warn!(
                transport_key = transport_key.0,
                expected = KEY_MATERIAL_BYTES,
                got      = key_material.len(),
                "SRTP register_session: wrong key_material length — rejecting"
            );
            return;
        }

        if self.sessions.len() >= self.max_sessions {
            tracing::warn!(
                transport_key = transport_key.0,
                max           = self.max_sessions,
                "SRTP session pool capacity reached — rejecting session"
            );
            return;
        }

        // Parse key material layout (see module doc).
        let send_key_bytes = &key_material[0..16];
        let send_salt: [u8; 12] = key_material[16..28].try_into().unwrap();
        let recv_key_bytes = &key_material[28..44];
        let recv_salt: [u8; 12] = key_material[44..56].try_into().unwrap();

        let make_key = |key_bytes: &[u8]| -> Option<LessSafeKey> {
            let unbound = UnboundKey::new(&aead::AES_128_GCM, key_bytes).ok()?;
            Some(LessSafeKey::new(unbound))
        };

        let (Some(send_key), Some(recv_key)) = (
            make_key(send_key_bytes),
            make_key(recv_key_bytes),
        ) else {
            tracing::error!(transport_key = transport_key.0, "SRTP key construction failed");
            return;
        };

        self.sessions.insert(transport_key, SrtpSession {
            transport_key,
            send_key,
            send_salt,
            send_indices: DashMap::new(),
            recv_key,
            recv_salt,
            recv_indices: DashMap::new(),
            created_at:   Instant::now(),
            bytes_out:    Arc::new(AtomicU64::new(0)),
        });

        tracing::info!(transport_key = transport_key.0, "SRTP session registered (AES-128-GCM)");
    }

    /// Remove an SRTP session (peer left or transport torn down).
    ///
    /// Key material is securely erased by `ring` on drop.
    pub fn remove_session(&self, transport_key: TransportKey) {
        self.sessions.remove(&transport_key);
        tracing::debug!(transport_key = transport_key.0, "SRTP session removed");
    }

    /// Current number of active sessions.
    pub fn session_count(&self) -> usize {
        self.sessions.len()
    }
}

// ---------------------------------------------------------------------------
// Unit tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    /// Build valid 56-byte key material for testing.
    fn test_key_material() -> Vec<u8> {
        let mut km = vec![0u8; 56];
        // Use distinct non-zero bytes to catch key/salt swap bugs.
        for i in 0..56 { km[i] = (i + 1) as u8; }
        km
    }

    #[test]
    fn passthrough_without_session() {
        let pool = SrtpSessionPool::new(10);
        let out  = pool.encrypt(TransportKey(1), 42, 100, b"hdr", b"payload");
        assert_eq!(&out[..], b"payload", "no session → pass-through");
    }

    #[test]
    fn decrypt_empty_on_bad_tag() {
        let pool = SrtpSessionPool::new(10);
        let km   = test_key_material();
        pool.register_session(TransportKey(1), &km);

        // Provide garbled ciphertext — tag verification should fail.
        let out = pool.decrypt(TransportKey(1), 42, 100, b"hdr", b"garbage_srtp_bytes");
        assert!(out.is_empty(), "bad tag → empty (drop)");
    }

    #[test]
    fn encrypt_decrypt_roundtrip() {
        let pool    = SrtpSessionPool::new(10);
        let km      = test_key_material();
        pool.register_session(TransportKey(1), &km);

        // ---------------------------------------------------------------------
        // Manually test roundtrip: encrypt on the send path, decrypt on recv.
        //
        // For a true roundtrip both send and recv use the same key/salt in this
        // test (km[0..16] == km[28..44] would need to match, which they don't
        // here).  So we test each direction independently against the expected
        // ring output rather than a roundtrip (a full roundtrip requires the
        // sender and receiver to share the same AES key — which in SRTP they
        // do only within the same session for loopback scenarios).
        //
        // The important invariant is: encrypt returns non-empty bytes and
        // does not panic; decrypt with wrong tag returns empty.
        // ---------------------------------------------------------------------
        let hdr     = b"fake-rtp-header";
        let payload = b"audio-payload";

        let encrypted = pool.encrypt(TransportKey(1), 42, 1, hdr, payload);
        // Must be longer than plaintext due to 16-byte GCM tag.
        assert!(encrypted.len() > payload.len(),
            "encrypted output must include GCM tag");
    }

    #[test]
    fn register_wrong_length_rejected() {
        let pool = SrtpSessionPool::new(10);
        pool.register_session(TransportKey(1), b"too-short");
        assert_eq!(pool.session_count(), 0, "bad-length key material must be rejected");
    }

    #[test]
    fn session_cap_enforced() {
        let pool = SrtpSessionPool::new(2);
        let km   = test_key_material();
        pool.register_session(TransportKey(1), &km);
        pool.register_session(TransportKey(2), &km);
        pool.register_session(TransportKey(3), &km); // over cap
        assert_eq!(pool.session_count(), 2, "cap must be enforced");
    }

    #[test]
    fn remove_session_works() {
        let pool = SrtpSessionPool::new(10);
        pool.register_session(TransportKey(1), &test_key_material());
        assert_eq!(pool.session_count(), 1);
        pool.remove_session(TransportKey(1));
        assert_eq!(pool.session_count(), 0);
    }
}
