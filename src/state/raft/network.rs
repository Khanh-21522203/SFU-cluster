//! Raft network transport — routes openraft RPCs between nodes via gRPC.
//!
//! openraft 0.10.x uses AFIT (native async fn in trait). Use plain
//! `async fn` in impl blocks — **not** `#[async_trait]`.
//!
//! ## Connection model
//!
//! Each `SfuRaftNetwork` instance carries a lazily-connected `tonic::transport::Channel`
//! (HTTP/2 multiplexed). All RPCs to the same peer reuse the same connection.
//! `connect_lazy()` defers the TCP handshake to the first RPC call.
//!
//! See `docs/control-plane/network.md § Raft transport`.

use crate::rpc::{raft_codec as codec, raft_proto as proto};
use crate::rpc::raft_proto::raft_service_client::RaftServiceClient;
use crate::state::raft::SfuTypeConfig;
use openraft::{
    BasicNode,
    network::RPCOption,
    network::v2::RaftNetworkV2,
    network::RaftNetworkFactory,
    raft::{AppendEntriesRequest, AppendEntriesResponse, VoteRequest, VoteResponse, SnapshotResponse},
    errors::{RPCError, StreamingError, Unreachable, ReplicationClosed},
    type_config::alias::{NodeIdOf, VoteOf, SnapshotOf},
};
use std::future::Future;
use tonic::transport::Channel;

// ---------------------------------------------------------------------------
// Factory
// ---------------------------------------------------------------------------

pub struct SfuRaftNetworkFactory;

impl SfuRaftNetworkFactory {
    pub fn new() -> Self { Self }
}

impl Default for SfuRaftNetworkFactory {
    fn default() -> Self { Self }
}

impl RaftNetworkFactory<SfuTypeConfig> for SfuRaftNetworkFactory {
    type Network = SfuRaftNetwork;

    async fn new_client(
        &mut self,
        target:      NodeIdOf<SfuTypeConfig>,
        target_node: &BasicNode,
    ) -> Self::Network {
        // connect_lazy() — TCP handshake deferred to first RPC call.
        let channel = Channel::from_shared(format!("http://{}", target_node.addr))
            .expect("valid peer URI")
            .connect_lazy();
        SfuRaftNetwork { target, target_addr: target_node.addr.clone(), channel }
    }
}

// ---------------------------------------------------------------------------
// Per-target Raft network client
// ---------------------------------------------------------------------------

const CHUNK_SIZE: usize = 512 * 1024; // 512 KiB

pub struct SfuRaftNetwork {
    pub target:      NodeIdOf<SfuTypeConfig>,
    pub target_addr: String,
    /// Multiplexed HTTP/2 connection to the target node.
    /// `RaftServiceClient::new(self.channel.clone())` is O(1) — just clones
    /// the channel handle, which internally shares the same TCP connection.
    channel:         Channel,
}

impl RaftNetworkV2<SfuTypeConfig> for SfuRaftNetwork {
    // ── AppendEntries ──────────────────────────────────────────────────────

    async fn append_entries(
        &mut self,
        rpc:  AppendEntriesRequest<SfuTypeConfig>,
        _opt: RPCOption,
    ) -> Result<AppendEntriesResponse<SfuTypeConfig>, RPCError<SfuTypeConfig>> {
        let mut client = RaftServiceClient::new(self.channel.clone());
        let req = codec::append_entries_request_to_proto(&rpc);

        let resp = client.append_entries(req).await
            .map_err(|e| RPCError::Unreachable(Unreachable::new(&e)))?;

        codec::append_entries_response_from_proto(resp.into_inner())
            .map_err(|e| RPCError::Unreachable(Unreachable::new(
                &std::io::Error::new(std::io::ErrorKind::InvalidData, e)
            )))
    }

    // ── Vote ───────────────────────────────────────────────────────────────

    async fn vote(
        &mut self,
        rpc:  VoteRequest<SfuTypeConfig>,
        _opt: RPCOption,
    ) -> Result<VoteResponse<SfuTypeConfig>, RPCError<SfuTypeConfig>> {
        let mut client = RaftServiceClient::new(self.channel.clone());
        let req = codec::vote_request_to_proto(&rpc);

        let resp = client.vote(req).await
            .map_err(|e| RPCError::Unreachable(Unreachable::new(&e)))?;

        codec::vote_response_from_proto(resp.into_inner())
            .map_err(|e| RPCError::Unreachable(Unreachable::new(
                &std::io::Error::new(std::io::ErrorKind::InvalidData, e)
            )))
    }

    // ── FullSnapshot ───────────────────────────────────────────────────────
    //
    // The snapshot bytes are split into 512 KiB chunks and streamed to the
    // target node. The first chunk carries the snapshot meta and leader vote.

    async fn full_snapshot(
        &mut self,
        vote:     VoteOf<SfuTypeConfig>,
        snapshot: SnapshotOf<SfuTypeConfig>,
        _cancel:  impl Future<Output = ReplicationClosed> + openraft::OptionalSend + 'static,
        _opt:     RPCOption,
    ) -> Result<SnapshotResponse<SfuTypeConfig>, StreamingError<SfuTypeConfig>> {
        let meta_proto = codec::snapshot_meta_to_proto(&snapshot.meta);
        let vote_proto = codec::vote_to_proto(&vote);
        let bytes = snapshot.snapshot.into_inner();

        // Build chunk list — handle the empty-snapshot edge case.
        let chunks: Vec<proto::SnapshotChunk> = if bytes.is_empty() {
            vec![proto::SnapshotChunk {
                data: vec![], offset: 0, is_last: true,
                meta: Some(meta_proto),
                leader_vote: Some(vote_proto),
            }]
        } else {
            let raw_chunks: Vec<&[u8]> = bytes.chunks(CHUNK_SIZE).collect();
            let total = raw_chunks.len();
            raw_chunks.iter().enumerate().map(|(i, chunk)| proto::SnapshotChunk {
                data: chunk.to_vec(),
                offset: (i * CHUNK_SIZE) as u64,
                is_last: i + 1 == total,
                meta:        if i == 0 { Some(meta_proto.clone()) } else { None },
                leader_vote: if i == 0 { Some(vote_proto.clone()) } else { None },
            }).collect()
        };

        let stream = futures_util::stream::iter(chunks.into_iter());
        let mut client = RaftServiceClient::new(self.channel.clone());

        let resp = client.full_snapshot(tonic::Request::new(stream)).await
            .map_err(|e| StreamingError::Unreachable(Unreachable::new(&e)))?;

        codec::snapshot_response_from_proto(resp.into_inner())
            .map_err(|e| StreamingError::Unreachable(Unreachable::new(
                &std::io::Error::new(std::io::ErrorKind::InvalidData, e)
            )))
    }
}
