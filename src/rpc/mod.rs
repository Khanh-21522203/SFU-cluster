//! gRPC module for inter-node Raft transport, SFU node control,
//! policy evaluation, gateway signaling, and operator admin.
//!
//! # Source modules
//!
//! - `raft_proto`       — generated tonic types from `proto/raft.proto`
//! - `raft_codec`       — `From`/`TryFrom` helpers between openraft types and proto
//! - `raft_server`      — tonic server impl of `RaftService` (inbound Raft RPCs)
//! - `sfu_node_proto`   — generated tonic types from `proto/sfu_node.proto`
//! - `sfu_node_server`  — tonic server impl of `SfuNodeControl`
//! - `sfu_node_client`  — gRPC client wrapper for `SfuNodeControl`
//! - `sfu_node_pool`    — lazy per-node client pool keyed by `NodeId`
//! - `policy_proto`     — generated tonic types from `proto/policy.proto`
//! - `signaling_proto`  — generated tonic types from `proto/signaling.proto`
//! - `admin_proto`      — generated tonic types from `proto/admin.proto`

/// Generated types from `proto/raft.proto`.
pub mod raft_proto {
    tonic::include_proto!("sfu.raft");
}

/// Generated types from `proto/sfu_node.proto`.
pub mod sfu_node_proto {
    tonic::include_proto!("sfu.node");
}

/// Generated types from `proto/policy.proto`.
pub mod policy_proto {
    tonic::include_proto!("sfu.policy");
}

/// Generated types from `proto/signaling.proto`.
pub mod signaling_proto {
    tonic::include_proto!("sfu.signaling");
}

/// Generated types from `proto/admin.proto`.
pub mod admin_proto {
    tonic::include_proto!("sfu.admin");
}

pub mod raft_codec;
pub mod raft_server;
pub mod sfu_node_server;
pub mod sfu_node_client;
pub mod sfu_node_pool;
