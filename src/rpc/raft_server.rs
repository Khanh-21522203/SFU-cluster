//! tonic server implementation of `RaftService`.
//!
//! This struct receives inbound Raft RPCs from peer nodes, decodes them via
//! `raft_codec`, and dispatches to the local `SfuRaft` handle.
//!
//! # Wiring
//!
//! ```rust,no_run
//! use sfu_cluster::rpc::raft_server::RaftRpcServer;
//! use sfu_cluster::rpc::raft_proto::raft_service_server::RaftServiceServer;
//!
//! // `raft` and `addr` are injected at startup by main.rs.
//! # let raft = unimplemented!();
//! # let addr: std::net::SocketAddr = "0.0.0.0:5051".parse().unwrap();
//! tonic::transport::Server::builder()
//!     .add_service(RaftServiceServer::new(RaftRpcServer::new(raft)))
//!     .serve(addr);
//! ```

use crate::rpc::{raft_codec as codec, raft_proto as proto};
use crate::rpc::raft_proto::raft_service_server::RaftService;
use crate::state::raft::SfuRaft;
use openraft::{
    Snapshot,
    type_config::alias::{SnapshotMetaOf, VoteOf},
};
use std::io::Cursor;
use tonic::{Request, Response, Status, Streaming};

fn status(msg: impl std::fmt::Display) -> Status {
    Status::internal(msg.to_string())
}

fn invalid(msg: impl std::fmt::Display) -> Status {
    Status::invalid_argument(msg.to_string())
}

/// Handles inbound Raft RPCs on behalf of the local `SfuRaft` node.
pub struct RaftRpcServer {
    raft: SfuRaft,
}

impl RaftRpcServer {
    pub fn new(raft: SfuRaft) -> Self {
        Self { raft }
    }
}

#[tonic::async_trait]
impl RaftService for RaftRpcServer {
    // ── AppendEntries ────────────────────────────────────────────────────

    async fn append_entries(
        &self,
        request: Request<proto::AppendEntriesRequest>,
    ) -> Result<Response<proto::AppendEntriesResponse>, Status> {
        let rpc = codec::append_entries_request_from_proto(request.into_inner())
            .map_err(invalid)?;
        let resp = self.raft.append_entries(rpc).await
            .map_err(|e| status(format!("append_entries failed: {e}")))?;
        Ok(Response::new(codec::append_entries_response_to_proto(&resp)))
    }

    // ── Vote ─────────────────────────────────────────────────────────────

    async fn vote(
        &self,
        request: Request<proto::VoteRequest>,
    ) -> Result<Response<proto::VoteResponse>, Status> {
        let rpc = codec::vote_request_from_proto(request.into_inner())
            .map_err(invalid)?;
        let resp = self.raft.vote(rpc).await
            .map_err(|e| status(format!("vote failed: {e}")))?;
        Ok(Response::new(codec::vote_response_to_proto(&resp)))
    }

    // ── FullSnapshot ──────────────────────────────────────────────────────
    //
    // Client streams 512 KiB chunks; we reassemble, decode meta + vote,
    // then call `raft.install_full_snapshot`.

    async fn full_snapshot(
        &self,
        request: Request<Streaming<proto::SnapshotChunk>>,
    ) -> Result<Response<proto::SnapshotResponse>, Status> {
        use crate::state::raft::SfuTypeConfig;

        let mut stream = request.into_inner();

        let mut assembled: Vec<u8> = Vec::new();
        let mut meta_opt: Option<SnapshotMetaOf<SfuTypeConfig>> = None;
        let mut vote_opt: Option<VoteOf<SfuTypeConfig>>          = None;

        while let Some(chunk) = stream.message().await? {
            if chunk.offset == 0 {
                if let Some(m) = chunk.meta {
                    meta_opt = Some(codec::snapshot_meta_from_proto(m).map_err(invalid)?);
                }
                if let Some(v) = chunk.leader_vote {
                    vote_opt = Some(codec::vote_from_proto(v).map_err(invalid)?);
                }
            }
            assembled.extend_from_slice(&chunk.data);
        }

        let meta = meta_opt
            .ok_or_else(|| invalid("snapshot stream missing meta in first chunk"))?;
        let vote = vote_opt
            .ok_or_else(|| invalid("snapshot stream missing leader_vote in first chunk"))?;

        let snapshot = Snapshot { meta, snapshot: Cursor::new(assembled) };

        let resp = self.raft.install_full_snapshot(vote, snapshot).await
            .map_err(|e| status(format!("install_full_snapshot failed: {e}")))?;

        Ok(Response::new(codec::snapshot_response_to_proto(&resp)))
    }
}
