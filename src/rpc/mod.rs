//! gRPC module for inter-node Raft transport and SFU node control.
//!
//! # Modules
//!
//! - `raft_proto`       — generated tonic types from `proto/raft.proto`
//! - `raft_codec`       — `From`/`TryFrom` helpers between openraft types and proto
//! - `raft_server`      — tonic server impl of `RaftService` (inbound Raft RPCs)
//! - `sfu_node_proto`   — generated tonic types from `proto/sfu_node.proto`
//! - `sfu_node_server`  — tonic server impl of `SfuNodeControl` (data-plane driver)
//! - `sfu_node_client`  — gRPC client wrapper implementing `SfuNodeClient` trait
//! - `sfu_node_pool`    — lazy per-node client pool keyed by `NodeId`

/// Generated types from `proto/raft.proto`.
pub mod raft_proto {
    tonic::include_proto!("sfu.raft");
}

/// Generated types from `proto/sfu_node.proto`.
pub mod sfu_node_proto {
    tonic::include_proto!("sfu.node");
}

pub mod raft_codec;
pub mod raft_server;
pub mod sfu_node_server;
pub mod sfu_node_client;
pub mod sfu_node_pool;
