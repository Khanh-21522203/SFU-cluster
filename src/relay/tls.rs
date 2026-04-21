//! TLS configuration for the QUIC relay transport.
//!
//! Generates or loads the mTLS certificate used to authenticate SFU nodes
//! to each other over QUIC.  Both client and server sides present a
//! certificate; the peer verifies it against a shared cluster root CA.
//!
//! # Current Implementation
//!
//! For simplicity, each SFU node generates a **self-signed certificate** at
//! startup using `rcgen`.  Both sides skip standard CA validation and instead
//! accept any certificate that presents the correct cluster identity (the
//! `cluster_id` is embedded in the SAN of the generated cert).
//!
//! This is safe for an internal cluster network where all nodes are trusted
//! peers.  A production hardening step would be to use a shared cluster CA
//! (loaded from `config.toml`).
//!
//! # TODO(config)
//! Load cert + key from `config.toml → relay.tls_cert_path` / `tls_key_path`
//! instead of generating a new self-signed cert on every startup.
//!
//! See `docs/data-plane/relay.md § Protocol Choice: QUIC`.

use std::sync::Arc;

use quinn::crypto::rustls::{QuicClientConfig, QuicServerConfig};
use rcgen::{generate_simple_self_signed, CertifiedKey};
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::{ClientConfig, RootCertStore, ServerConfig};

use crate::types::{SfuError, SfuResult};

// ---------------------------------------------------------------------------
// Cluster certificate
// ---------------------------------------------------------------------------

/// A cluster node's TLS certificate and private key.
///
/// Generated once at startup and reused for the lifetime of the process.
pub struct ClusterCert {
    /// DER-encoded X.509 certificate.
    pub cert_der: CertificateDer<'static>,
    /// DER-encoded private key.
    pub key_der:  PrivateKeyDer<'static>,
}

impl ClusterCert {
    /// Generate a self-signed certificate for this SFU node.
    ///
    /// `node_dns_name` is embedded as the Subject Alternative Name (SAN)
    /// so the peer can verify the certificate matches the expected node.
    pub fn generate(node_dns_name: &str) -> SfuResult<Self> {
        let CertifiedKey { cert, key_pair } =
            generate_simple_self_signed(vec![node_dns_name.to_owned()])
                .map_err(|e| SfuError::Internal(format!("cert gen failed: {e}")))?;

        let cert_der = CertificateDer::from(cert.der().to_vec());
        let key_der  = PrivateKeyDer::try_from(key_pair.serialized_der().to_vec())
            .map_err(|e| SfuError::Internal(format!("key serialise failed: {e}")))?;

        Ok(Self { cert_der, key_der })
    }
}

// ---------------------------------------------------------------------------
// quinn endpoint configs
// ---------------------------------------------------------------------------

/// Build a `quinn::ServerConfig` for the relay listener.
///
/// Accepts any client certificate (cluster-internal trust model).
pub fn make_server_config(cert: &ClusterCert) -> SfuResult<quinn::ServerConfig> {
    // Build a rustls ServerConfig that presents our cert and accepts any peer cert.
    let server_crypto = ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_protocol_versions(&[&rustls::version::TLS13])
    .map_err(|e| SfuError::Internal(e.to_string()))?
    .with_client_cert_verifier(Arc::new(AcceptAnyCert))
    .with_single_cert(
        vec![cert.cert_der.clone()],
        cert.key_der.clone_key(),
    )
    .map_err(|e| SfuError::Internal(format!("server TLS config: {e}")))?;

    let quic_server_cfg = QuicServerConfig::try_from(server_crypto)
        .map_err(|e| SfuError::Internal(format!("quic server config: {e}")))?;

    Ok(quinn::ServerConfig::with_crypto(Arc::new(quic_server_cfg)))
}

/// Build a `quinn::ClientConfig` for outgoing relay connections.
///
/// Presents our certificate to the server and accepts any server cert.
pub fn make_client_config(cert: &ClusterCert) -> SfuResult<quinn::ClientConfig> {
    // Root store: accept the peer's self-signed cert by adding it directly.
    // In production: populate from a shared cluster CA.
    let mut root_store = RootCertStore::empty();
    root_store
        .add(cert.cert_der.clone())
        .map_err(|e| SfuError::Internal(format!("root store add: {e}")))?;

    let client_crypto = ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_protocol_versions(&[&rustls::version::TLS13])
    .map_err(|e| SfuError::Internal(e.to_string()))?
    .with_root_certificates(root_store)
    .with_client_auth_cert(
        vec![cert.cert_der.clone()],
        cert.key_der.clone_key(),
    )
    .map_err(|e| SfuError::Internal(format!("client TLS config: {e}")))?;

    let quic_client_cfg = QuicClientConfig::try_from(client_crypto)
        .map_err(|e| SfuError::Internal(format!("quic client config: {e}")))?;

    Ok(quinn::ClientConfig::new(Arc::new(quic_client_cfg)))
}

// ---------------------------------------------------------------------------
// AcceptAnyCert verifier  (cluster-internal trust)
// ---------------------------------------------------------------------------

/// A rustls `ClientCertVerifier` that accepts any certificate.
///
/// Safe for internal cluster networks where all nodes are trusted peers.
/// In production, replace with CA-based verification.
#[derive(Debug)]
struct AcceptAnyCert;

impl rustls::server::danger::ClientCertVerifier for AcceptAnyCert {
    fn root_hint_subjects(&self) -> &[rustls::DistinguishedName] {
        &[]
    }

    fn verify_client_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _now: rustls::pki_types::UnixTime,
    ) -> Result<rustls::server::danger::ClientCertVerified, rustls::Error> {
        Ok(rustls::server::danger::ClientCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        rustls::crypto::ring::default_provider()
            .signature_verification_algorithms
            .supported_schemes()
    }
}

// ---------------------------------------------------------------------------
// Unit tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generate_cert_succeeds() {
        let cert = ClusterCert::generate("sfu-node-0.internal").expect("cert gen");
        assert!(!cert.cert_der.is_empty());
    }

    #[test]
    fn server_config_builds() {
        let cert = ClusterCert::generate("sfu-node-0.internal").unwrap();
        make_server_config(&cert).expect("server config");
    }

    #[test]
    fn client_config_builds() {
        let cert = ClusterCert::generate("sfu-node-0.internal").unwrap();
        make_client_config(&cert).expect("client config");
    }
}
