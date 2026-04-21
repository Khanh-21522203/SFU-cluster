//! `UdpChannelConn` — implements `webrtc_util::Conn` over in-memory channels.
//!
//! The `dtls` crate needs a `Conn + Send + Sync` socket abstraction to
//! perform the DTLS handshake.  WebRTC SFUs multiplex all peers on a shared
//! UDP socket and demux by source address.  This means we cannot give the
//! DTLS crate a real OS socket per peer; instead we give it this channel-based
//! adapter.
//!
//! # Operation
//!
//! * **Ingress**: When the pipeline classifies a packet as `PacketKind::Dtls`
//!   for transport key K, it calls `PeerTransport::feed_dtls(data)`, which
//!   calls `UdpChannelConn::send_to_dtls_engine(data)`.  The DTLS engine
//!   (`DTLSConn`) then sees it as if it came from the OS socket.
//!
//! * **Egress**: The DTLS engine calls `send(&self, buf)` to send DTLS
//!   records.  `UdpChannelConn` forwards them to a `send_tx` channel.  The
//!   `PeerTransport` task reads from `send_rx` and writes to the real UDP
//!   socket via the `UdpSender` trait.
//!
//! This is a well-established pattern in embedded/server WebRTC implementations
//! (pion, libwebrtc, mediasoup all do the same thing).

use std::any::Any;
use std::io::{self, ErrorKind};
use std::net::SocketAddr;
use std::sync::Arc;

use async_trait::async_trait;
use tokio::sync::{mpsc, Mutex};
use webrtc_util::{Conn, Result as UtilResult};

// We need to re-export `webrtc_util::Error` through the `Result` alias.
// webrtc_util's Error maps directly to io::Error-like types.

/// The sender side: the DTLS engine calls `send()` here; we forward to the
/// real UDP socket via the transport task.
pub type DtlsEgressSender = mpsc::Sender<Vec<u8>>;
/// The receiver side: the transport task reads egress bytes and sends via UDP.
pub type DtlsEgressReceiver = mpsc::Receiver<Vec<u8>>;

/// An mpsc-backed `Conn` implementation for the `dtls` crate.
///
/// # Thread Safety
/// `Mutex` guards the ingress receiver so only one `recv_from` runs at a time.
/// This is consistent with how `DTLSConn` calls `recv_from` — sequentially.
pub struct UdpChannelConn {
    /// Bytes injected by `feed_dtls()` → received by the DTLS engine.
    ingress_rx: Mutex<mpsc::Receiver<Vec<u8>>>,
    /// Cloneable ingress sender (used by the external feeder).
    pub ingress_tx: mpsc::Sender<Vec<u8>>,
    /// Bytes produced by DTLS engine → forwarded to the real UDP socket.
    egress_tx: mpsc::Sender<Vec<u8>>,
    /// Addresses for the `local_addr` / `remote_addr` stubs.
    pub local:  SocketAddr,
    pub remote: SocketAddr,
}

impl UdpChannelConn {
    /// Create a new `UdpChannelConn`.
    ///
    /// Returns the conn (for the DTLS engine) and the egress receiver
    /// (consumed by the transport task to forward to the real socket).
    pub fn new(
        local:  SocketAddr,
        remote: SocketAddr,
        buf:    usize,
    ) -> (Arc<Self>, DtlsEgressReceiver) {
        let (ingress_tx, ingress_rx) = mpsc::channel::<Vec<u8>>(buf);
        let (egress_tx,  egress_rx)  = mpsc::channel::<Vec<u8>>(buf);

        let conn = Arc::new(Self {
            ingress_rx: Mutex::new(ingress_rx),
            ingress_tx,
            egress_tx,
            local,
            remote,
        });

        (conn, egress_rx)
    }
}

fn broken_pipe(msg: &str) -> io::Error {
    io::Error::new(ErrorKind::BrokenPipe, msg)
}

#[async_trait]
impl Conn for UdpChannelConn {
    /// Not needed for DTLS server mode; no-op.
    async fn connect(&self, _addr: SocketAddr) -> UtilResult<()> {
        Ok(())
    }

    /// Receive bytes that were injected via `ingress_tx.send()`.
    async fn recv(&self, buf: &mut [u8]) -> UtilResult<usize> {
        let (n, _) = self.recv_from(buf).await?;
        Ok(n)
    }

    /// Receive bytes + source address injected via the ingress channel.
    async fn recv_from(&self, buf: &mut [u8]) -> UtilResult<(usize, SocketAddr)> {
        let mut rx = self.ingress_rx.lock().await;
        match rx.recv().await {
            Some(data) => {
                let n = data.len().min(buf.len());
                buf[..n].copy_from_slice(&data[..n]);
                Ok((n, self.remote))
            }
            None => Err(broken_pipe("ingress channel closed").into()),
        }
    }

    /// Send bytes produced by the DTLS engine to the egress channel.
    async fn send(&self, buf: &[u8]) -> UtilResult<usize> {
        self.egress_tx
            .send(buf.to_vec())
            .await
            .map_err(|e| io::Error::new(ErrorKind::BrokenPipe, e.to_string()))?;
        Ok(buf.len())
    }

    /// Send bytes *to a specific address* — same as `send()` for our channel adapter.
    async fn send_to(&self, buf: &[u8], _target: SocketAddr) -> UtilResult<usize> {
        self.send(buf).await
    }

    fn local_addr(&self) -> UtilResult<SocketAddr> {
        Ok(self.local)
    }

    fn remote_addr(&self) -> Option<SocketAddr> {
        Some(self.remote)
    }

    async fn close(&self) -> UtilResult<()> {
        Ok(())
    }

    fn as_any(&self) -> &(dyn Any + Send + Sync) {
        self
    }
}

// ---------------------------------------------------------------------------
// Unit tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn ingress_egress_roundtrip() {
        let local:  SocketAddr = "127.0.0.1:5000".parse().unwrap();
        let remote: SocketAddr = "127.0.0.1:6000".parse().unwrap();

        let (conn, mut egress_rx) = UdpChannelConn::new(local, remote, 16);

        // Feed a packet into ingress.
        conn.ingress_tx.send(b"hello-dtls".to_vec()).await.unwrap();

        // DTLS engine calls recv_from.
        let mut buf = [0u8; 256];
        let (n, src) = conn.recv_from(&mut buf).await.unwrap();
        assert_eq!(&buf[..n], b"hello-dtls");
        assert_eq!(src, remote);

        // DTLS engine sends a response.
        conn.send(b"dtls-reply").await.unwrap();
        let out = egress_rx.recv().await.unwrap();
        assert_eq!(out, b"dtls-reply");
    }

    #[tokio::test]
    async fn local_and_remote_addr() {
        let local:  SocketAddr = "10.0.0.1:4444".parse().unwrap();
        let remote: SocketAddr = "10.0.0.2:5555".parse().unwrap();
        let (conn, _) = UdpChannelConn::new(local, remote, 4);
        assert_eq!(conn.local_addr().unwrap(), local);
        assert_eq!(conn.remote_addr().unwrap(), remote);
    }
}
