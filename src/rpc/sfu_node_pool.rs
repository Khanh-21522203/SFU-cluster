//! Connection pool for `SfuNodeGrpcClient` instances.
//!
//! Maintains one gRPC channel per SFU node, identified by `NodeId`.
//! Connections are created lazily on first use and cached for reuse.
//!
//! # Usage
//!
//! ```rust,no_run
//! # use sfu_cluster::rpc::sfu_node_pool::SfuNodeClientPool;
//! # use sfu_cluster::types::NodeId;
//! let pool = SfuNodeClientPool::new();
//! // Register a node's gRPC address at startup / node discovery time:
//! pool.register_node_addr(NodeId("sfu-2".into()), "http://10.0.0.2:5052".into());
//! // Then call pool.get_or_connect(&node_id).await in async context to push tables.
//! ```

use std::sync::Arc;
use dashmap::DashMap;

use crate::types::{NodeId, SfuError, SfuResult};
use super::sfu_node_client::SfuNodeGrpcClient;

// ---------------------------------------------------------------------------
// Pool
// ---------------------------------------------------------------------------

/// Thread-safe pool of `SfuNodeGrpcClient`s, keyed by `NodeId`.
pub struct SfuNodeClientPool {
    /// Established clients (cheaply cloneable tonic channels).
    clients:  DashMap<NodeId, SfuNodeGrpcClient>,
    /// Node → gRPC address map, populated by `register_node_addr`.
    addr_map: DashMap<NodeId, String>,
}

impl SfuNodeClientPool {
    pub fn new() -> Self {
        Self {
            clients:  DashMap::new(),
            addr_map: DashMap::new(),
        }
    }

    /// Register the gRPC address for a node so `get_or_connect` can reach it.
    ///
    /// Should be called whenever a `RegisterNode` Raft command is committed.
    pub fn register_node_addr(&self, node_id: NodeId, grpc_addr: String) {
        tracing::debug!(%node_id, %grpc_addr, "SfuNodeClientPool: registered addr");
        self.addr_map.insert(node_id, grpc_addr);
    }

    /// Remove a node's address and client (called when a node is declared Dead).
    pub fn remove_node(&self, node_id: &NodeId) {
        self.clients.remove(node_id);
        self.addr_map.remove(node_id);
    }

    /// Get or lazily connect to the SFU node identified by `node_id`.
    ///
    /// Returns a clone of the client (cheap — tonic channels are `Arc`-backed).
    pub async fn get_or_connect(&self, node_id: &NodeId) -> SfuResult<SfuNodeGrpcClient> {
        // Fast path — client already connected.
        if let Some(c) = self.clients.get(node_id) {
            return Ok(c.clone());
        }

        // Slow path — connect and cache.
        let addr = self
            .addr_map
            .get(node_id)
            .ok_or_else(|| {
                SfuError::Internal(format!(
                    "SfuNodeClientPool: no gRPC address registered for node {node_id}"
                ))
            })?
            .clone();

        let client = SfuNodeGrpcClient::connect(addr).await?;
        self.clients.insert(node_id.clone(), client.clone());
        tracing::info!(%node_id, "SfuNodeClientPool: connected");
        Ok(client)
    }
}

impl Default for SfuNodeClientPool {
    fn default() -> Self { Self::new() }
}
