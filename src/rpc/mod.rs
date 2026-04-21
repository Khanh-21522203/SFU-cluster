//! gRPC module for inter-node Raft transport.
//!
//! # Modules
//!
//! - `raft_proto`  — generated tonic types from `proto/raft.proto`
//! - `raft_codec`  — `From`/`TryFrom` helpers between openraft types and proto
//! - `raft_server` — tonic server impl of `RaftService` (inbound RPCs)
//!
//! # Usage
//!
//! ```rust,no_run
//! use sfu_cluster::rpc::raft_server::RaftRpcServer;
//! use sfu_cluster::rpc::raft_proto::raft_service_server::RaftServiceServer;
//!
//! // `raft_handle` and `addr` are provided by main.rs at startup.
//! async fn wire(raft_handle: sfu_cluster::state::raft::SfuRaft,
//!               addr: std::net::SocketAddr) -> anyhow::Result<()> {
//!     let server = RaftRpcServer::new(raft_handle);
//!     tonic::transport::Server::builder()
//!         .add_service(RaftServiceServer::new(server))
//!         .serve(addr).await?;
//!     Ok(())
//! }
//! ```

/// Generated types from `proto/raft.proto`.
pub mod raft_proto {
    // The build script compiles `proto/raft.proto` → `$OUT_DIR/sfu.raft.rs`.
    tonic::include_proto!("sfu.raft");
}

pub mod raft_codec;
pub mod raft_server;
