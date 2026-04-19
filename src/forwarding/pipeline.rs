//! Ingress/Egress pipeline orchestration.
//!
//! Wires together the full forwarding pipeline:
//!
//! **Ingress:** UDP recv → SRTP decrypt → parse RTP → jitter buffer → router
//! **Egress:** router → SSRC rewrite → SRTP encrypt → UDP send
//!
//! See `docs/data-plane/forwarding.md § Pipeline`.

use crate::forwarding::router::RtpRouter;
use crate::forwarding::srtp::SrtpSessionPool;
use crate::forwarding::subscription_table::SubscriptionTableHandle;
use crate::forwarding::ssrc_rewriter::SsrcRewriterMap;
use crate::forwarding::nack_buffer::NackBufferMap;
use crate::forwarding::rtcp::RtcpEngine;
use std::sync::Arc;

/// The full forwarding pipeline for an SFU node.
///
/// Owns all forwarding components and manages the ingress/egress loops.
pub struct ForwardingPipeline {
    pub router:     RtpRouter,
    pub srtp_pool:  Arc<SrtpSessionPool>,
    pub table:      Arc<SubscriptionTableHandle>,
    // TODO: UDP socket handle
    // TODO: Jitter buffer (optional)
    // TODO: Batch processing configuration
}

impl ForwardingPipeline {
    /// Create the forwarding pipeline with all components.
    pub fn new(table: Arc<SubscriptionTableHandle>) -> Self {
        let srtp_pool      = Arc::new(SrtpSessionPool::new(2000));
        let ssrc_rewriters = Arc::new(SsrcRewriterMap::new());
        let nack_buffers   = Arc::new(NackBufferMap::new(2048, 200));
        let rtcp_engine    = Arc::new(RtcpEngine::new(500, 2000, 100));

        let router = RtpRouter::new(
            table.clone(),
            srtp_pool.clone(),
            ssrc_rewriters,
            nack_buffers,
            rtcp_engine,
        );

        Self { router, srtp_pool, table }
    }

    /// Start the ingress loop: read UDP packets and route them.
    ///
    /// This is the main event loop for the data plane. Runs until shutdown.
    pub async fn run_ingress(&self) {
        // TODO: Bind UDP socket
        // TODO: Loop:
        //   1. recvmmsg batch (up to 64 packets)
        //   2. SRTP decrypt each packet
        //   3. Parse RTP header + extensions
        //   4. Insert into jitter buffer (if enabled)
        //   5. Drain jitter buffer → router.route_packet()
        //   6. Yield to tokio runtime
        todo!("Implement ingress loop")
    }
}
