# SFU Cluster Platform — Software Architecture & Skeleton Code

> **Derived from:** All 8 documentation files in `/docs`
> **Goal:** Enable 4–5 engineers to work in parallel without deviating from the system design.
> **Layout:** Single Rust crate, module-based structure.

---

## 1. High-Level Architecture

```mermaid
flowchart TB
    subgraph Binaries["Compiled Binaries"]
        BIN_MAIN["sfu-cluster binary\nsrc/main.rs\n--role={gateway|node|control|full}"]
        BIN_PE["policy-executor binary\nsrc/bin/policy_executor.rs\n(separate process)"]
    end

    subgraph DP["Data Plane Modules (microsecond path)"]
        FWD["forwarding::\n• SubscriptionTable (RCU)\n• RTP Router\n• SRTP decrypt/encrypt\n• SSRC Rewriter\n• NACK Buffer\n• Simulcast Gate"]
        RELAY["relay::\n• QUIC connection mgr\n• Stream lifecycle\n• Packet framing\n• Backpressure"]
    end

    subgraph CP["Control Plane Modules (millisecond path)"]
        CTRL["control::\n• room_manager::\n• subscription_engine::\n• health::\n• workers::"]
        GW["gateway::\n• WebSocket server\n• gRPC signaling\n• Auth (JWT)\n• Rate limiter"]
        ADMIN["admin::\n• REST/gRPC admin API\n• Drain / Rebalance\n• Metrics endpoint"]
    end

    subgraph State["State Module"]
        STORE["state::\n• raft:: (openraft)\n• gossip:: (SWIM)\n• RaftCommand FSM\n• GossipEntry model"]
    end

    subgraph Policy["Policy Module"]
        POL["policy::\n• 6 policy traits\n• Default implementations\n• PolicyClient (gRPC)"]
    end

    subgraph Foundation["Foundation Modules"]
        TYPES["types::\n• IDs (RoomId, PeerId, NodeId)\n• Enums (PeerState, NodeHealth)\n• Error types\n• Core domain structs"]
        PROTO["proto::\n• tonic codegen\n• Shared message types"]
        CONFIG["config::\n• TOML parsing\n• All config sections\n• Validation"]
        METRICS["metrics::\n• Prometheus counters/gauges\n• OpenTelemetry spans\n• Metric registry"]
    end

    BIN_MAIN --> GW & CTRL & FWD & RELAY & ADMIN & STORE & CONFIG
    BIN_PE --> POL & PROTO

    GW --> CTRL
    CTRL --> STORE & POL
    CTRL -->|"push SubscriptionTable"| FWD
    CTRL -->|"open/close relay"| RELAY
    FWD -->|"lock-free read"| FWD
    RELAY --> FWD

    CTRL & GW & FWD & RELAY & ADMIN & STORE --> TYPES
    CTRL & GW & POL & ADMIN --> PROTO
    CTRL & GW & FWD & RELAY & ADMIN --> METRICS
```

### Data Flow Summary

| Flow | Path | Latency |
|------|------|---------|
| Client signaling | Client → `gateway` → `control` → `state` → SFU Node | ms |
| Subscription push | `control` → gRPC → SFU Node `forwarding` `Arc::swap` | < 5 ms |
| RTP hot path | UDP → `forwarding` (decrypt → route → encrypt) → UDP | µs |
| Inter-node relay | `forwarding` → `relay` (QUIC stream) → remote `forwarding` | ms |
| Policy call | `control` → gRPC → `policy-executor` binary (50 ms deadline) | ≤ 50 ms |
| State write | `control` → `state::raft` quorum write | 5–50 ms |
| State read (hot) | `control` / SFU → `state::gossip` cache | < 1 ms |

---

## 2. Project Structure

```
sfu-cluster/
├── Cargo.toml                              # Single crate — one [package], two [[bin]] targets
├── build.rs                                # tonic-build for .proto codegen
│
├── src/
│   ├── lib.rs                              # Library root — pub mod declarations for all modules
│   ├── main.rs                             # Binary entry point: --role dispatch
│   │
│   ├── bin/
│   │   └── policy_executor.rs              # Second binary: Policy Executor gRPC server
│   │
│   ├── types/                              # Foundation: shared domain types
│   │   ├── mod.rs
│   │   ├── ids.rs                          # RoomId, PeerId, NodeId, TrackId, TransportKey
│   │   ├── enums.rs                        # PeerState, NodeHealth, MediaKind, PlacementStrategy
│   │   ├── domain.rs                       # RoomTopology, ParticipantState, NodeCapacity, etc.
│   │   └── error.rs                        # SfuError, SfuResult
│   │
│   ├── proto/                              # Protobuf generated code
│   │   └── mod.rs                          # pub mod for tonic-generated modules
│   │
│   ├── config/                             # Configuration (TOML)
│   │   ├── mod.rs
│   │   └── sections.rs                     # NodeConfig, IceConfig, RelayConfig, etc.
│   │
│   ├── metrics/                            # Observability
│   │   ├── mod.rs
│   │   ├── prometheus.rs                   # Counter/Gauge/Histogram definitions
│   │   └── tracing.rs                      # OpenTelemetry setup
│   │
│   ├── state/                              # Cluster State Store (Raft + Gossip)
│   │   ├── mod.rs                          # ClusterStateStore trait
│   │   ├── raft/
│   │   │   ├── mod.rs
│   │   │   ├── store.rs                    # RaftStateMachine (openraft)
│   │   │   ├── commands.rs                 # RaftCommand enum
│   │   │   └── client.rs                   # RaftClient (write + read API)
│   │   └── gossip/
│   │       ├── mod.rs
│   │       ├── swim.rs                     # SWIM protocol implementation
│   │       ├── entry.rs                    # GossipEntry model
│   │       └── cache.rs                    # Local gossip cache + TTL
│   │
│   ├── forwarding/                         # RTP Forwarding Engine (data plane hot path)
│   │   ├── mod.rs
│   │   ├── subscription_table.rs           # SubscriptionTable, EgressEntry, RCU pointer
│   │   ├── router.rs                       # RTP Router (hot path core)
│   │   ├── srtp.rs                         # SRTP encrypt/decrypt, session pool
│   │   ├── ssrc_rewriter.rs                # SSRC rewriting + sequence continuity
│   │   ├── simulcast_gate.rs               # Layer gating logic
│   │   ├── nack_buffer.rs                  # Ring buffer for NACK retransmit
│   │   ├── jitter_buffer.rs                # Optional reordering buffer
│   │   ├── rtcp.rs                         # RTCP engine: TWCC, PLI, FIR, NACK
│   │   └── pipeline.rs                     # Ingress + Egress pipeline orchestration
│   │
│   ├── relay/                              # Inter-SFU QUIC Relay
│   │   ├── mod.rs                          # RelayManagerApi trait
│   │   ├── connection.rs                   # QUIC ConnectionManager (quinn)
│   │   ├── stream.rs                       # Per-SSRC stream lifecycle
│   │   ├── framing.rs                      # Relay packet header (12-byte framing)
│   │   ├── backpressure.rs                 # Stalled/Failed state machine
│   │   └── health.rs                       # Relay health checker (5 s ping)
│   │
│   ├── policy/                             # Policy Framework
│   │   ├── mod.rs
│   │   ├── traits.rs                       # 6 policy traits
│   │   ├── defaults.rs                     # Built-in default implementations
│   │   ├── client.rs                       # PolicyClient (gRPC client with timeout+fallback)
│   │   └── context.rs                      # PolicyContext builder
│   │
│   ├── control/                            # Control Plane Services
│   │   ├── mod.rs
│   │   ├── room_manager/
│   │   │   ├── mod.rs
│   │   │   ├── lifecycle.rs                # Create/Destroy/GC
│   │   │   ├── placement.rs                # Placement decision flow + validation
│   │   │   ├── topology.rs                 # Multi-node topology tracking
│   │   │   ├── cascade.rs                  # Cascade relay graph construction
│   │   │   └── migration.rs                # Migration coordinator (4-phase)
│   │   ├── subscription_engine/
│   │   │   ├── mod.rs
│   │   │   ├── plan.rs                     # SubscriptionPlan computation
│   │   │   ├── diff.rs                     # Plan diff algorithm
│   │   │   ├── relay_demand.rs             # Relay demand matrix computation
│   │   │   ├── push.rs                     # Push SubscriptionTable to SFU nodes
│   │   │   └── versioning.rs               # Plan version ordering
│   │   ├── health/
│   │   │   ├── mod.rs
│   │   │   ├── monitor.rs                  # NodeHealthMonitor
│   │   │   ├── failure.rs                  # Failure declaration flow
│   │   │   └── rebalancing.rs              # Rebalancing evaluator
│   │   └── workers.rs                      # Background workers (heartbeat, GC, metrics, relay audit)
│   │
│   ├── gateway/                            # Signal Gateway
│   │   ├── mod.rs
│   │   ├── websocket.rs                    # WebSocket signaling server
│   │   ├── grpc.rs                         # gRPC signaling server
│   │   ├── auth.rs                         # JWT / HMAC authentication
│   │   ├── rate_limiter.rs                 # Per-room, per-IP rate limits
│   │   └── session.rs                      # Signaling session state machine
│   │
│   └── admin/                              # Cluster Admin API
│       ├── mod.rs
│       ├── routes.rs                       # REST endpoints
│       └── grpc.rs                         # gRPC admin service
│
├── proto/                                  # Canonical .proto source files
│   ├── signaling.proto
│   ├── control.proto
│   ├── state.proto
│   ├── policy.proto
│   └── admin.proto
│
├── config/
│   └── default.toml                        # Example configuration
│
└── docs/                                   # Existing documentation (unchanged)
```

### Cargo.toml Layout

```toml
[package]
name = "sfu-cluster"
version = "0.1.0"
edition = "2024"

[[bin]]
name = "sfu-cluster"
path = "src/main.rs"

[[bin]]
name = "policy-executor"
path = "src/bin/policy_executor.rs"

[dependencies]
# Async runtime
tokio = { version = "1", features = ["full"] }
# gRPC
tonic = "0.12"
prost = "0.13"
# QUIC relay
quinn = "0.11"
# Raft consensus
openraft = "0.10"
# Configuration
serde = { version = "1", features = ["derive"] }
toml = "0.8"
# RCU for SubscriptionTable
arc-swap = "1"
# CLI
clap = { version = "4", features = ["derive"] }
# Observability
prometheus = "0.13"
tracing = "0.1"
tracing-opentelemetry = "0.25"
# Crypto
ring = "0.17"
# Bytes
bytes = "1"
# Error handling
anyhow = "1"
thiserror = "2"
# Async traits
async-trait = "0.1"

[build-dependencies]
tonic-build = "0.12"
```

---

## 3. Module Responsibilities

### Foundation Layer

---

#### `types`

| Does | Does NOT |
|------|----------|
| Define `RoomId`, `PeerId`, `NodeId`, `TrackId`, `TransportKey` newtypes | Contain any business logic |
| Define enums: `PeerState`, `NodeHealth`, `MediaKind`, `PlacementStrategy` | Import any other module in this project |
| Define core domain structs: `RoomTopology`, `ParticipantState`, `NodeCapacity`, `RoomConfig` | Handle protobuf — conversions live in `proto` |
| Define `SfuError` / `SfuResult` error types | Handle serialization beyond `serde` derives |

---

#### `proto`

| Does | Does NOT |
|------|----------|
| Re-export tonic-generated code from `build.rs` | Contain hand-written business logic |
| Provide `From<Proto> for DomainType` conversions | Own the canonical domain types (those live in `types`) |
| Define gRPC service stubs: signaling, control, policy, admin | Implement any gRPC server logic |

---

#### `config`

| Does | Does NOT |
|------|----------|
| Parse `config.toml` into strongly-typed `SfuConfig` struct | Provide runtime hot-reload (v1) |
| Validate config values (ranges, required fields) | Define domain-behavior defaults (those are in docs) |
| Expose per-section structs matching TOML `[sections]` | Import control/forwarding modules |

---

#### `metrics`

| Does | Does NOT |
|------|----------|
| Define all Prometheus metrics (gauges, counters, histograms) | Collect metrics — each module increments its own counters |
| Provide OpenTelemetry tracing setup | Own the HTTP `/metrics` endpoint (that's `admin`) |
| Expose a global `MetricsRegistry` | Depend on any business logic module |

---

### Data Plane Layer

---

#### `forwarding`

| Does | Does NOT |
|------|----------|
| Own the `SubscriptionTable` struct and RCU `Arc` pointer | Make any network calls or gRPC requests |
| Implement RTP Router hot-path loop | Decide which tracks to subscribe to (control plane does that) |
| SRTP decrypt/encrypt via `SrtpSessionPool` | Manage ICE/DTLS state machines |
| SSRC rewriting with sequence continuity | Know about rooms, peers, or placement |
| Simulcast layer gating | Touch the state store |
| NACK ring buffer + retransmission | Import `control` or `state` |
| TWCC timestamp recording + feedback generation | |
| PLI/FIR generation with rate limiting | |

---

#### `relay`

| Does | Does NOT |
|------|----------|
| Manage QUIC connections via quinn (1 per node-pair) | Decide when to open/close relay streams (SE does that) |
| Per-SSRC bidirectional stream lifecycle | Parse or decrypt RTP payloads |
| Relay packet framing (12-byte header) | Know about subscriptions or rooms |
| Backpressure state machine (Active → Stalled → Failed) | Import `control` |
| Relay stream renewal + auto-close (20 s deadline) | |
| Relay health checking (5 s ping per connection) | |

---

### Control Plane Layer

---

#### `control`

| Does | Does NOT |
|------|----------|
| **room_manager:** room lifecycle, placement validation, topology tracking, cascade graph, migration coordination | Implement placement/subscription algorithms (policy does that) |
| **subscription_engine:** compute plans, diff, push to SFU nodes, manage relay demand matrix, plan versioning | Forward RTP packets |
| **health:** heartbeat tracking, SWIM integration, failure declaration, rebalancing trigger | Own QUIC relay connections |
| **workers:** heartbeat sender, session GC, relay audit, metrics collector | Own the gossip or Raft protocol implementations |
| Trigger SE recomputes from Raft commit events | Serve client-facing signaling (gateway does that) |

---

#### `gateway`

| Does | Does NOT |
|------|----------|
| WebSocket + gRPC signaling server | Touch RTP/RTCP packets |
| JWT/HMAC authentication | Make placement decisions |
| Per-room, per-IP rate limiting | Own room state |
| Signaling session state machine (Connected → Authenticated → InRoom) | Write to the state store directly |
| Forward events to Room Manager | |
| Relay ICE restart signals to clients | |

---

#### `admin`

| Does | Does NOT |
|------|----------|
| HTTP REST + gRPC admin endpoints | Make autonomous decisions |
| Expose `/metrics` (Prometheus) | Own cluster state |
| Drain, rebalance, capacity override operations | Implement drain/rebalance logic (delegates to `control`) |

---

### State Layer

---

#### `state`

| Does | Does NOT |
|------|----------|
| `openraft` integration: state machine, log storage, client API | Implement room or subscription logic |
| SWIM gossip protocol: probing, indirect probes, suspect/dead | Know about RTP forwarding |
| `GossipEntry` model with TTL and version-based conflict resolution | Import `control` |
| Local gossip cache with TTL-based expiry | |
| `RaftCommand` enum matching all documented commands | |

---

### Policy Layer

---

#### `policy`

| Does | Does NOT |
|------|----------|
| Define 6 policy traits as Rust traits | Implement custom product-specific policies |
| Provide built-in default implementations for all 6 | Make gRPC calls (the `client` submodule does) |
| `PolicyClient`: gRPC client with 50 ms timeout, fallback | Import `control` or `state` |
| `PolicyContext` builder from domain types | |

---

## 4. Key Interfaces / Contracts

### 4.1 SubscriptionTable (Data Plane ↔ Control Plane boundary)

```rust
// src/forwarding/subscription_table.rs

/// The ONLY writable interface between control plane and data plane.
/// Written by the control plane via Arc::swap.
/// Read lock-free by the forwarding hot path.
pub struct SubscriptionTable {
    pub version: u64,
    pub entries: HashMap<u32, Vec<EgressEntry>>,  // SSRC → egress list
}

pub struct EgressEntry {
    pub subscriber_id:    PeerId,
    pub transport_key:    TransportKey,
    pub simulcast_config: LayerConfig,
    pub max_bitrate_kbps: u32,
    pub active:           bool,
    pub ssrc_remap:       u32,
}

/// Atomic pointer — control plane swaps, forwarding reads.
pub type SubscriptionTableHandle = Arc<ArcSwap<SubscriptionTable>>;
```

### 4.2 RoomManager (Control Plane internal API)

```rust
// src/control/room_manager/mod.rs

#[async_trait]
pub trait RoomManagerApi: Send + Sync {
    async fn create_room(&self, room_id: RoomId, config: RoomConfig) -> SfuResult<()>;
    async fn destroy_room(&self, room_id: &RoomId) -> SfuResult<()>;
    async fn participant_join(&self, room_id: &RoomId, peer: PeerInfo, offer_sdp: String)
        -> SfuResult<JoinResponse>;
    async fn participant_leave(&self, room_id: &RoomId, peer_id: &PeerId) -> SfuResult<()>;
    async fn handle_node_failed(&self, node_id: &NodeId) -> SfuResult<()>;
    async fn handle_rebalancing_needed(&self, node_id: &NodeId) -> SfuResult<()>;
}
```

### 4.3 SubscriptionEngine (Control Plane internal API)

```rust
// src/control/subscription_engine/mod.rs

#[async_trait]
pub trait SubscriptionEngineApi: Send + Sync {
    /// Full recompute for a room (triggered by topology change).
    async fn recompute_subscriptions(
        &self,
        room_id: &RoomId,
        topology: &RoomTopology,
        trigger: SubscriptionTrigger,
    ) -> SfuResult<()>;

    /// Partial update: layer config only (no relay changes).
    async fn update_layer_hint(
        &self,
        node_id: &NodeId,
        subscriber_id: &PeerId,
        track_id: &TrackId,
        new_layer: LayerConfig,
    ) -> SfuResult<()>;
}
```

### 4.4 StateStore (Raft + Gossip unified API)

```rust
// src/state/mod.rs

#[async_trait]
pub trait ClusterStateStore: Send + Sync {
    // --- Strong tier (Raft) writes ---
    async fn write_command(&self, cmd: RaftCommand) -> SfuResult<u64>;  // returns version

    // --- Strong tier reads (linearizable) ---
    async fn get_room_placement(&self, room_id: &RoomId) -> SfuResult<Option<RoomPlacement>>;

    // --- Hot tier (Gossip) reads ---
    fn get_room_topology(&self, room_id: &RoomId) -> Option<RoomTopology>;
    fn get_node_capacity(&self, node_id: &NodeId) -> Option<NodeCapacity>;
    fn get_cluster_snapshot(&self) -> ClusterSnapshot;

    // --- Hot tier writes (gossip publish) ---
    fn publish_gossip(&self, key: &str, value: GossipEntry);

    // --- Raft commit event subscription ---
    fn subscribe_commits(&self) -> broadcast::Receiver<RaftCommitEvent>;
}
```

### 4.5 Policy Traits

```rust
// src/policy/traits.rs

#[async_trait]
pub trait PlacementPolicy: Send + Sync {
    async fn evaluate_placement(&self, context: &PolicyContext, peer: &PeerInfo)
        -> SfuResult<PlacementDecision>;
}

#[async_trait]
pub trait SubscriptionPolicy: Send + Sync {
    async fn compute_subscriptions(&self, context: &PolicyContext, subscriber_id: &PeerId)
        -> SfuResult<SubscriptionPlan>;
}

#[async_trait]
pub trait LayerHintPolicy: Send + Sync {
    async fn recommend_layer(&self, context: &PolicyContext, subscriber_id: &PeerId,
        track_id: &TrackId, available_bandwidth_kbps: u32) -> SfuResult<LayerConfig>;
}

#[async_trait]
pub trait RebalancingPolicy: Send + Sync {
    async fn evaluate_rebalancing(&self, context: &PolicyContext, trigger_node: &NodeId,
        trigger: RebalancingTrigger) -> SfuResult<RebalancingDecision>;
}

#[async_trait]
pub trait CascadeRoutingPolicy: Send + Sync {
    async fn select_relay_path(&self, context: &PolicyContext, publisher_node: &NodeId,
        subscriber_node: &NodeId) -> SfuResult<RelayPath>;
}

#[async_trait]
pub trait EvictionPolicy: Send + Sync {
    async fn rank_evictions(&self, context: &PolicyContext, node_id: &NodeId,
        peers: &[PeerStats]) -> SfuResult<Vec<PeerId>>;
}
```

### 4.6 Relay Manager (Data Plane API for Control Plane)

```rust
// src/relay/mod.rs

#[async_trait]
pub trait RelayManagerApi: Send + Sync {
    async fn open_relay_stream(&self, target_node: &NodeId, ssrc: u32,
        publisher_peer_id: &PeerId) -> SfuResult<RelayStreamId>;
    async fn close_relay_stream(&self, target_node: &NodeId, ssrc: u32) -> SfuResult<()>;
    async fn renew_relay_streams(&self, target_node: &NodeId, active_ssrcs: &[u32])
        -> SfuResult<()>;
    fn subscribe_stream_events(&self) -> broadcast::Receiver<RelayStreamEvent>;
}
```

### 4.7 SFU Node Control (gRPC service on each SFU node)

```rust
// Defined in proto/control.proto, implemented as a tonic service

#[async_trait]
pub trait SfuNodeControl: Send + Sync {
    async fn set_subscription_table(&self, req: SetSubscriptionTableRequest)
        -> SfuResult<SetSubscriptionTableResponse>;
    async fn update_layer_config(&self, req: UpdateLayerConfigRequest) -> SfuResult<()>;
    async fn init_ice(&self, req: InitIceRequest) -> SfuResult<InitIceResponse>;
    async fn prepare_peer(&self, req: PreparePeerRequest) -> SfuResult<NewIceCredentials>;
    async fn teardown_peer(&self, req: TeardownPeerRequest) -> SfuResult<()>;
    async fn begin_pre_migration_relay(&self, req: PreMigrationRelayRequest) -> SfuResult<()>;
}
```

---

## 5. Skeleton Code

### 5.1 `lib.rs` — Module Root

```rust
// src/lib.rs

pub mod types;
pub mod proto;
pub mod config;
pub mod metrics;
pub mod state;
pub mod forwarding;
pub mod relay;
pub mod policy;
pub mod control;
pub mod gateway;
pub mod admin;
```

### 5.2 `types` — Core Domain Types

```rust
// src/types/ids.rs

/// Globally unique room identifier (caller-provided).
#[derive(Debug, Clone, Hash, Eq, PartialEq, Ord, PartialOrd)]
pub struct RoomId(pub String);

/// Unique peer identifier within the cluster.
#[derive(Debug, Clone, Hash, Eq, PartialEq, Ord, PartialOrd)]
pub struct PeerId(pub String);

/// Unique SFU node identifier.
#[derive(Debug, Clone, Hash, Eq, PartialEq, Ord, PartialOrd)]
pub struct NodeId(pub String);

/// Unique track identifier (publisher_id + track index).
#[derive(Debug, Clone, Hash, Eq, PartialEq)]
pub struct TrackId(pub String);

/// Index into the SRTP session pool on an SFU node.
#[derive(Debug, Clone, Copy, Hash, Eq, PartialEq)]
pub struct TransportKey(pub u32);

// TODO: Implement Display, serde::Serialize/Deserialize for all ID types
// TODO: Consider using Uuid or u64 for PeerId/NodeId for performance
```

```rust
// src/types/enums.rs

/// Participant lifecycle state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PeerState {
    Connecting,
    Active,
    Migrating,
    Leaving,
}

/// Node health as determined by SWIM gossip + NHM.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodeHealth {
    Alive,
    Suspect,
    Dead,
}

/// Media kind for a track.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MediaKind {
    Audio,
    Video,
}

/// Room placement strategy (from RoomConfig).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlacementStrategy {
    CoLocation,
    GeoAware,
    Policy,
}

/// Reason the Room Manager chose a specific node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlacementReason {
    CoLocation,
    GeoProximity,
    LoadBalance,
    PolicyCustom,
}
```

```rust
// src/types/domain.rs

use crate::types::ids::*;
use crate::types::enums::*;
use std::collections::HashMap;
use std::time::Instant;

/// Full room topology — the Room Manager's view of a room.
#[derive(Debug, Clone)]
pub struct RoomTopology {
    pub room_id:      RoomId,
    pub participants: HashMap<PeerId, ParticipantState>,
    pub node_groups:  HashMap<NodeId, Vec<PeerId>>,
    pub relay_graph:  Vec<(NodeId, NodeId)>,
    pub version:      u64,
}

/// Per-participant state within a room.
#[derive(Debug, Clone)]
pub struct ParticipantState {
    pub peer_id:          PeerId,
    pub node:             NodeId,
    pub publisher_tracks: Vec<TrackInfo>,
    pub subscriptions:    Vec<TrackId>,
    pub joined_at:        Instant,
    pub state:            PeerState,
}

/// Information about a published track.
#[derive(Debug, Clone)]
pub struct TrackInfo {
    pub track_id:         TrackId,
    pub kind:             MediaKind,
    pub ssrc:             u32,
    pub bitrate_kbps:     u32,
    pub available_layers: Vec<SimulcastLayer>,
}

/// Simulcast layer descriptor.
#[derive(Debug, Clone, Copy)]
pub struct SimulcastLayer {
    pub spatial:      u8,
    pub temporal:     u8,
    pub bitrate_kbps: u32,
}

/// Simulcast layer config (used in EgressEntry and policy hints).
#[derive(Debug, Clone, Copy)]
pub struct LayerConfig {
    pub spatial:  u8,
    pub temporal: u8,
}

/// Node capacity snapshot from gossip hot tier.
#[derive(Debug, Clone)]
pub struct NodeCapacity {
    pub node_id:              NodeId,
    pub region:               String,
    pub data_center:          String,
    pub cpu_load_pct:         f32,
    pub active_streams:       u32,
    pub egress_bandwidth_gbps: f32,
    pub active_rooms:         u32,
    pub active_peers:         u32,
    pub health:               NodeHealth,
    pub reported_at_unix_ms:  i64,
}

/// Cluster-wide snapshot assembled from gossip for policy calls.
#[derive(Debug, Clone)]
pub struct ClusterSnapshot {
    pub nodes: Vec<NodeCapacity>,
}

/// Room configuration (set at creation time).
#[derive(Debug, Clone)]
pub struct RoomConfig {
    pub placement_strategy:    PlacementStrategy,
    pub co_location_threshold: u32,
    pub max_participants:      u32,
    pub jitter_buffer_ms:      u32,
    pub policy_hints:          HashMap<String, String>,
}

// TODO: Add Default implementations
// TODO: Add serde derives for config deserialization
```

```rust
// src/types/error.rs

use thiserror::Error;

#[derive(Debug, Error)]
pub enum SfuError {
    #[error("room not found: {0}")]
    RoomNotFound(String),

    #[error("node not found: {0}")]
    NodeNotFound(String),

    #[error("peer not found: {0}")]
    PeerNotFound(String),

    #[error("no capacity available")]
    NoCapacity,

    #[error("raft write failed: {0}")]
    RaftError(String),

    #[error("policy timeout after {0}ms")]
    PolicyTimeout(u64),

    #[error("policy executor unreachable")]
    PolicyUnreachable,

    #[error("relay connection failed: {0}")]
    RelayError(String),

    #[error("internal error: {0}")]
    Internal(String),
}

pub type SfuResult<T> = Result<T, SfuError>;
```

```rust
// src/types/mod.rs

pub mod ids;
pub mod enums;
pub mod domain;
pub mod error;

pub use ids::*;
pub use enums::*;
pub use domain::*;
pub use error::*;
```

---

### 5.3 `forwarding` — Subscription Table (RCU)

```rust
// src/forwarding/subscription_table.rs

use arc_swap::ArcSwap;
use std::collections::HashMap;
use std::sync::Arc;
use crate::types::{PeerId, TransportKey, LayerConfig};

/// Entry describing how to forward a packet to one subscriber.
#[derive(Debug, Clone)]
pub struct EgressEntry {
    pub subscriber_id:    PeerId,
    pub transport_key:    TransportKey,
    pub simulcast_config: LayerConfig,
    pub max_bitrate_kbps: u32,
    pub active:           bool,
    pub ssrc_remap:       u32,
}

/// Immutable snapshot of the subscription routing table.
/// Key: publisher SSRC as received on this node.
/// Value: list of subscribers that should receive this SSRC.
#[derive(Debug)]
pub struct SubscriptionTable {
    pub version: u64,
    pub entries: HashMap<u32, Vec<EgressEntry>>,
}

impl SubscriptionTable {
    pub fn empty() -> Self {
        Self { version: 0, entries: HashMap::new() }
    }

    /// Look up egress entries for a given publisher SSRC.
    /// Called on every RTP packet — must be O(1).
    #[inline]
    pub fn lookup(&self, ssrc: u32) -> &[EgressEntry] {
        self.entries.get(&ssrc).map(|v| v.as_slice()).unwrap_or(&[])
    }
}

/// Thread-safe handle to the current SubscriptionTable.
/// Forwarding tasks: call `load()` to get an Arc (atomic, no lock).
/// Control plane task: call `swap()` to install a new snapshot.
pub struct SubscriptionTableHandle {
    inner: ArcSwap<SubscriptionTable>,
}

impl SubscriptionTableHandle {
    pub fn new() -> Self {
        Self { inner: ArcSwap::new(Arc::new(SubscriptionTable::empty())) }
    }

    /// Called by the forwarding hot path. Atomic load, zero allocation.
    #[inline]
    pub fn load(&self) -> arc_swap::Guard<Arc<SubscriptionTable>> {
        self.inner.load()
    }

    /// Called by the control plane client task. Swaps in a new snapshot.
    pub fn swap(&self, new_table: SubscriptionTable) -> Arc<SubscriptionTable> {
        self.inner.swap(Arc::new(new_table))
    }

    pub fn current_version(&self) -> u64 {
        self.inner.load().version
    }
}

// TODO: Implement SubscriptionTable GC (background worker drops old snapshots)
// TODO: Add metrics: sfu_subscription_table_version gauge
```

---

### 5.4 `forwarding` — RTP Router (Hot Path)

```rust
// src/forwarding/router.rs

use crate::forwarding::subscription_table::SubscriptionTableHandle;
use crate::forwarding::srtp::SrtpSessionPool;
use crate::forwarding::ssrc_rewriter::SsrcRewriterMap;
use crate::forwarding::simulcast_gate;
use crate::forwarding::nack_buffer::NackBufferMap;
use crate::forwarding::rtcp::RtcpEngine;
use std::sync::Arc;

/// Parsed RTP packet (after SRTP decrypt).
pub struct RtpPacket {
    pub ssrc:           u32,
    pub sequence:       u16,
    pub timestamp:      u32,
    pub payload:        bytes::Bytes,
    pub spatial_layer:  u8,
    pub temporal_layer: u8,
    // TODO: Add TWCC transport-wide sequence number
    // TODO: Add RTP header extensions (RID, etc.)
}

/// The RTP Router — core of the forwarding hot path.
///
/// For each incoming RTP packet:
/// 1. Load SubscriptionTable snapshot (atomic, zero-cost)
/// 2. Look up SSRC → Vec<EgressEntry>
/// 3. For each active EgressEntry:
///    a. Check simulcast layer gate
///    b. Rewrite SSRC + sequence number
///    c. Re-encrypt with subscriber's SRTP context
///    d. Send via UDP
pub struct RtpRouter {
    table_handle:    Arc<SubscriptionTableHandle>,
    srtp_pool:       Arc<SrtpSessionPool>,
    ssrc_rewriters:  Arc<SsrcRewriterMap>,
    nack_buffers:    Arc<NackBufferMap>,
    rtcp_engine:     Arc<RtcpEngine>,
}

impl RtpRouter {
    pub fn new(
        table_handle:   Arc<SubscriptionTableHandle>,
        srtp_pool:      Arc<SrtpSessionPool>,
        ssrc_rewriters: Arc<SsrcRewriterMap>,
        nack_buffers:   Arc<NackBufferMap>,
        rtcp_engine:    Arc<RtcpEngine>,
    ) -> Self {
        Self { table_handle, srtp_pool, ssrc_rewriters, nack_buffers, rtcp_engine }
    }

    /// Route a single decrypted RTP packet to all matching subscribers.
    ///
    /// INVARIANT: This method MUST NOT block, allocate, or make syscalls
    /// other than the final UDP sendmsg per subscriber.
    pub async fn route_packet(&self, packet: &RtpPacket) -> RouteResult {
        let table = self.table_handle.load();

        // TODO: self.nack_buffers.store(packet.ssrc, packet.sequence, &packet.payload);
        // TODO: self.rtcp_engine.record_twcc_arrival(packet);

        let egress_entries = table.lookup(packet.ssrc);
        let mut forwarded = 0u32;
        let mut dropped = 0u32;

        for entry in egress_entries {
            if !entry.active {
                dropped += 1;
                continue;
            }
            if !simulcast_gate::should_forward(packet, &entry.simulcast_config) {
                dropped += 1;
                continue;
            }

            // TODO: SSRC rewrite + sequence adjustment
            // TODO: SRTP re-encrypt with subscriber's context
            // TODO: UDP send to subscriber

            forwarded += 1;
        }

        RouteResult { forwarded, dropped }
    }
}

pub struct RouteResult {
    pub forwarded: u32,
    pub dropped:   u32,
}
```

---

### 5.5 `forwarding` — Simulcast Gate

```rust
// src/forwarding/simulcast_gate.rs

use crate::forwarding::router::RtpPacket;
use crate::types::LayerConfig;

/// Check whether an RTP packet should be forwarded based on the
/// subscriber's simulcast layer configuration.
///
/// Packets with spatial or temporal layer exceeding the config are dropped.
#[inline]
pub fn should_forward(packet: &RtpPacket, config: &LayerConfig) -> bool {
    packet.spatial_layer  <= config.spatial &&
    packet.temporal_layer <= config.temporal
}

// TODO: Add layer identification logic per codec:
//   VP8: RID header extension (RFC 8851)
//   VP9: payload descriptor (SpatialLayerIndex, TemporalLayerIndex)
//   AV1: Dependency Descriptor extension (W3C)
//   H.264: RID header extension
```

---

### 5.6 `forwarding` — Module Root

```rust
// src/forwarding/mod.rs

pub mod subscription_table;
pub mod router;
pub mod srtp;
pub mod ssrc_rewriter;
pub mod simulcast_gate;
pub mod nack_buffer;
pub mod jitter_buffer;
pub mod rtcp;
pub mod pipeline;

pub use subscription_table::{SubscriptionTable, SubscriptionTableHandle, EgressEntry};
pub use router::{RtpRouter, RtpPacket, RouteResult};
```

---

### 5.7 `relay` — QUIC Connection Manager

```rust
// src/relay/connection.rs

use crate::types::{NodeId, PeerId, SfuResult};
use std::collections::HashMap;
use tokio::sync::RwLock;

/// Manages QUIC connections to peer SFU nodes.
/// One connection per node-pair, established lazily on first relay request.
pub struct RelayConnectionManager {
    local_node_id: NodeId,
    connections:   RwLock<HashMap<NodeId, RelayConnection>>,
    // TODO: quinn::Endpoint
    // TODO: TLS config
    // TODO: Idle timeout config
}

struct RelayConnection {
    peer_node_id: NodeId,
    streams:      HashMap<u32, RelayStream>,
    state:        ConnectionState,
    // TODO: quinn::Connection handle
}

enum ConnectionState { Connecting, Active, Failed }

impl RelayConnectionManager {
    pub fn new(local_node_id: NodeId) -> Self {
        Self { local_node_id, connections: RwLock::new(HashMap::new()) }
    }

    /// Open a relay stream for a specific SSRC to a target node.
    pub async fn open_stream(&self, target_node: &NodeId, ssrc: u32,
        publisher_peer_id: &PeerId) -> SfuResult<RelayStreamId> {
        // TODO: Get or create QUIC connection to target_node
        // TODO: Open bidirectional QUIC stream
        // TODO: Send relay header with SSRC + PeerId
        // TODO: Register stream in connection's stream map
        todo!("Implement open_stream")
    }

    /// Close a relay stream. Sends RELAY_FIN, waits 500 ms drain.
    pub async fn close_stream(&self, target_node: &NodeId, ssrc: u32) -> SfuResult<()> {
        // TODO: Send RELAY_FIN flag
        // TODO: Wait 500ms drain window
        // TODO: Close QUIC stream
        todo!("Implement close_stream")
    }

    /// Renew relay streams to prevent auto-close (20 s deadline).
    pub async fn renew_streams(&self, target_node: &NodeId, active_ssrcs: &[u32]) -> SfuResult<()> {
        // TODO: Reset auto-close timer for each SSRC
        todo!("Implement renew_streams")
    }
}

#[derive(Debug, Clone, Copy, Hash, Eq, PartialEq)]
pub struct RelayStreamId(pub u64);

struct RelayStream {
    id:       RelayStreamId,
    ssrc:     u32,
    peer_id:  PeerId,
    state:    RelayStreamState,
    // TODO: quinn stream handles, auto-close deadline
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum RelayStreamState { Opening, Active, Draining, Stalled, Failed, Expired }
```

---

### 5.8 `relay` — Packet Framing

```rust
// src/relay/framing.rs

use bytes::{BufMut, BytesMut};
use crate::types::SfuResult;

pub const RELAY_PROTOCOL_VERSION: u8 = 0x01;
pub const HEADER_SIZE: usize = 12;

pub mod flags {
    pub const RELAY_FIN: u8 = 0b0000_0001;
    pub const KEYFRAME:  u8 = 0b0000_0010;
}

/// 12-byte relay packet header.
#[derive(Debug, Clone)]
pub struct RelayPacketHeader {
    pub version:        u8,
    pub flags:          u8,
    pub ssrc:           u32,
    pub payload_length: u32,
    pub peer_id:        u16,
}

impl RelayPacketHeader {
    pub fn encode(&self, buf: &mut BytesMut) {
        buf.put_u8(self.version);
        buf.put_u8(self.flags);
        buf.put_u32(self.ssrc);
        buf.put_u32(self.payload_length);
        buf.put_u16(self.peer_id);
    }

    pub fn decode(buf: &mut impl bytes::Buf) -> SfuResult<Self> {
        // TODO: Validate sufficient bytes + version
        todo!("Implement decode")
    }

    pub fn is_fin(&self) -> bool      { self.flags & flags::RELAY_FIN != 0 }
    pub fn is_keyframe(&self) -> bool  { self.flags & flags::KEYFRAME != 0 }
}
```

---

### 5.9 `state` — Raft Commands & State Machine

```rust
// src/state/raft/commands.rs

use crate::types::{RoomId, PeerId, NodeId, RoomConfig};
use std::net::SocketAddr;

/// All write operations to the Raft strong tier.
#[derive(Debug, Clone)]
pub enum RaftCommand {
    PlaceParticipant   { room_id: RoomId, peer_id: PeerId, node_id: NodeId, version: u64 },
    EvictParticipant   { room_id: RoomId, peer_id: PeerId },
    RegisterNode       { node_id: NodeId, advertise_addr: SocketAddr, region: String, data_center: String },
    DeregisterNode     { node_id: NodeId },
    DeclareNodeFailed  { node_id: NodeId, detected_at_ms: i64, rooms_affected: Vec<RoomId> },
    CreateRoom         { room_id: RoomId, config: RoomConfig },
    DestroyRoom        { room_id: RoomId },
}

// TODO: serde Serialize/Deserialize for log storage
// TODO: to_bytes() / from_bytes() for log entry encoding
```

```rust
// src/state/raft/store.rs

use crate::state::raft::commands::RaftCommand;
use crate::types::*;
use std::collections::HashMap;
use tokio::sync::broadcast;

/// Event emitted when a Raft log entry is applied.
/// The Subscription Engine subscribes to this channel.
#[derive(Debug, Clone)]
pub struct RaftCommitEvent {
    pub command:  RaftCommand,
    pub version:  u64,
    pub topology: Option<RoomTopology>,
}

/// In-memory state machine applied by the Raft log.
pub struct RaftStateMachine {
    rooms:    HashMap<RoomId, RoomPlacement>,
    nodes:    HashMap<NodeId, NodeRegistration>,
    failures: HashMap<NodeId, NodeFailureRecord>,
    commit_tx: broadcast::Sender<RaftCommitEvent>,
    // TODO: Gossip publisher for hot tier propagation
}

#[derive(Debug, Clone)]
pub struct RoomPlacement {
    pub room_id: RoomId,
    pub participants: Vec<ParticipantPlacement>,
    pub version: u64,
}

#[derive(Debug, Clone)]
pub struct ParticipantPlacement {
    pub peer_id: PeerId,
    pub node_id: NodeId,
    pub state:   PeerState,
}

#[derive(Debug, Clone)]
pub struct NodeRegistration {
    pub node_id: NodeId,
    pub advertise_addr: std::net::SocketAddr,
    pub region: String,
    pub data_center: String,
}

#[derive(Debug, Clone)]
pub struct NodeFailureRecord {
    pub node_id: NodeId,
    pub detected_at_ms: i64,
    pub rooms_affected: Vec<RoomId>,
}

impl RaftStateMachine {
    /// Apply a committed Raft command. Must be deterministic.
    pub fn apply(&mut self, cmd: RaftCommand) -> RaftCommitEvent {
        // TODO: Match on cmd variant, update internal state
        // TODO: Build RoomTopology for room-affecting commands
        // TODO: Propagate to gossip hot tier
        // TODO: Broadcast RaftCommitEvent
        todo!("Implement apply")
    }
}

// TODO: Implement openraft::StateMachineTrait
// TODO: Implement snapshot/restore
```

---

### 5.10 `state` — Gossip Cache

```rust
// src/state/gossip/cache.rs

use crate::types::{RoomId, NodeId, RoomTopology, NodeCapacity, ClusterSnapshot};
use std::collections::HashMap;
use std::sync::RwLock;
use std::time::{Duration, Instant};

/// Versioned gossip entry with TTL.
#[derive(Debug, Clone)]
pub struct GossipEntry {
    pub key:        String,
    pub value:      Vec<u8>,
    pub version:    u64,
    pub expires_at: Instant,
    pub origin:     NodeId,
}

/// Local gossip cache — < 1 ms reads for all hot tier data.
pub struct GossipCache {
    entries: RwLock<HashMap<String, GossipEntry>>,
}

impl GossipCache {
    pub fn new() -> Self {
        Self { entries: RwLock::new(HashMap::new()) }
    }

    /// Insert or update. Higher version wins (last-write-wins).
    pub fn upsert(&self, entry: GossipEntry) {
        // TODO: Version comparison, insert/update
        todo!()
    }

    /// Read by key. Returns None if expired or missing.
    pub fn get(&self, key: &str) -> Option<GossipEntry> {
        // TODO: TTL check
        todo!()
    }

    pub fn get_room_topology(&self, room_id: &RoomId) -> Option<RoomTopology> { todo!() }
    pub fn get_node_capacity(&self, node_id: &NodeId) -> Option<NodeCapacity> { todo!() }
    pub fn get_cluster_snapshot(&self) -> ClusterSnapshot { todo!() }

    /// Background GC: remove expired entries (every 10 s).
    pub fn gc_expired(&self) { todo!() }
}

pub mod ttl {
    use std::time::Duration;
    pub const NODE_CAPACITY:        Duration = Duration::from_secs(5);
    pub const NODE_HEALTH:          Duration = Duration::from_secs(5);
    pub const ROOM_TOPOLOGY:        Duration = Duration::from_secs(30);
    pub const RELAY_GRAPH:          Duration = Duration::from_secs(15);
    pub const SUBSCRIPTION_VERSION: Duration = Duration::from_secs(10);
}
```

---

### 5.11 `policy` — Traits & Default Implementations

```rust
// src/policy/defaults.rs

use crate::policy::traits::*;
use crate::types::*;

/// Default PlacementPolicy: co-location for small rooms, lowest-CPU for large.
pub struct DefaultPlacementPolicy;

#[async_trait::async_trait]
impl PlacementPolicy for DefaultPlacementPolicy {
    async fn evaluate_placement(&self, context: &PolicyContext, peer: &PeerInfo)
        -> SfuResult<PlacementDecision> {
        // TODO: Co-locate if room < threshold; otherwise lowest-CPU ALIVE node
        todo!("Implement default placement")
    }
}

/// Default SubscriptionPolicy: eager ≤ 8, active-speaker above.
pub struct DefaultSubscriptionPolicy;

#[async_trait::async_trait]
impl SubscriptionPolicy for DefaultSubscriptionPolicy {
    async fn compute_subscriptions(&self, context: &PolicyContext, subscriber_id: &PeerId)
        -> SfuResult<SubscriptionPlan> {
        // TODO: Eager for ≤ 8 participants, last-4-speakers above
        todo!("Implement default subscription")
    }
}

pub struct DefaultLayerHintPolicy;       // TODO: highest layer ≤ 80% of available BW
pub struct DefaultRebalancingPolicy;     // TODO: CPU > 85% for 30s → migrate 20% idle-first
pub struct DefaultCascadeRoutingPolicy;  // TODO: always direct path
pub struct DefaultEvictionPolicy;        // TODO: idle → audio-only → lowest bitrate → most recent
```

---

### 5.12 `policy` — gRPC Client with Timeout & Fallback

```rust
// src/policy/client.rs

use crate::policy::traits::*;
use crate::policy::defaults::*;
use crate::types::*;
use std::time::Duration;

/// Policy client wrapping gRPC calls with timeout + fallback.
pub struct PolicyClient {
    timeout:          Duration,
    fallback_mode:    FallbackMode,
    last_good_cache:  LastGoodCache,
    default_policies: DefaultPolicies,
    // TODO: tonic gRPC channel
}

#[derive(Debug, Clone, Copy)]
pub enum FallbackMode { LastGood, BuiltinDefault }

struct DefaultPolicies {
    placement:       DefaultPlacementPolicy,
    subscription:    DefaultSubscriptionPolicy,
    layer_hint:      DefaultLayerHintPolicy,
    rebalancing:     DefaultRebalancingPolicy,
    cascade_routing: DefaultCascadeRoutingPolicy,
    eviction:        DefaultEvictionPolicy,
}

struct LastGoodCache {
    // TODO: HashMap<PolicyType, (Instant, Box<dyn Any>)>
}

impl PolicyClient {
    pub async fn new(endpoint: &str, timeout_ms: u64, fallback: FallbackMode)
        -> SfuResult<Self> {
        // TODO: Establish tonic gRPC channel
        todo!()
    }

    pub async fn evaluate_placement(&self, context: &PolicyContext, peer: &PeerInfo)
        -> SfuResult<PlacementDecision> {
        // TODO: gRPC call with deadline → timeout → fallback
        // TODO: OpenTelemetry span: policy.placement
        // TODO: Metrics: sfu_policy_call_duration_ms
        todo!()
    }

    // TODO: compute_subscriptions, recommend_layer, evaluate_rebalancing,
    //       select_cascade_path, rank_evictions — same pattern
}
```

---

### 5.13 `control` — Room Manager

```rust
// src/control/room_manager/mod.rs

pub mod lifecycle;
pub mod placement;
pub mod topology;
pub mod cascade;
pub mod migration;

use crate::types::*;
use crate::state::ClusterStateStore;
use crate::policy::client::PolicyClient;
use crate::control::subscription_engine::SubscriptionEngineApi;
use std::sync::Arc;

/// The Room Manager — highest-stakes control plane service.
pub struct RoomManager {
    state_store:         Arc<dyn ClusterStateStore>,
    policy_client:       Arc<PolicyClient>,
    subscription_engine: Arc<dyn SubscriptionEngineApi>,
    // TODO: Signal gateway handle for ICE restart signaling
    // TODO: SFU node control client pool
    // TODO: Migration rate limiter
}

impl RoomManager {
    pub fn new(
        state_store: Arc<dyn ClusterStateStore>,
        policy_client: Arc<PolicyClient>,
        subscription_engine: Arc<dyn SubscriptionEngineApi>,
    ) -> Self {
        Self { state_store, policy_client, subscription_engine }
    }

    /// Handle a new participant joining a room.
    ///
    /// Flow: read topology → PlacementPolicy → validate → Raft write →
    ///       init ICE → trigger SE recompute → return answer SDP.
    pub async fn participant_join(&self, room_id: &RoomId, peer: PeerInfo,
        offer_sdp: String) -> SfuResult<JoinResponse> {
        // Step 1: Read topology from in-memory Raft mirror
        // Step 2: Read cluster snapshot from gossip
        // Step 3: Call PlacementPolicy
        // Step 4: Validate (capacity check)
        // Step 5: Raft write (PlaceParticipant)
        // Step 6: Signal SFU node (InitICE)
        // Step 7: Trigger SE recompute
        // Step 8: Return answer SDP
        todo!("Implement participant_join")
    }

    /// Handle node failure from NHM.
    pub async fn handle_node_failed(&self, node_id: &NodeId) -> SfuResult<()> {
        // TODO: Get rooms on failed node
        // TODO: PlacementPolicy for orphaned peers
        // TODO: Batch Raft writes
        // TODO: Signal ICE restart (< 3s target)
        todo!("Implement handle_node_failed")
    }
}

pub struct JoinResponse {
    pub answer_sdp:     String,
    pub ice_candidates: Vec<String>,
}
```

---

### 5.14 `control` — Subscription Engine

```rust
// src/control/subscription_engine/mod.rs

pub mod plan;
pub mod diff;
pub mod relay_demand;
pub mod push;
pub mod versioning;

use crate::types::*;
use crate::state::ClusterStateStore;
use crate::policy::client::PolicyClient;
use crate::relay::RelayManagerApi;
use std::sync::Arc;

#[derive(Debug, Clone)]
pub enum SubscriptionTrigger {
    ParticipantJoined(PeerId),
    ParticipantLeft(PeerId),
    TrackAdded(TrackId),
    TrackRemoved(TrackId),
    ManualChange(PeerId),
    ParticipantMigrated(PeerId),
}

#[async_trait::async_trait]
pub trait SubscriptionEngineApi: Send + Sync {
    async fn recompute_subscriptions(&self, room_id: &RoomId,
        topology: &RoomTopology, trigger: SubscriptionTrigger) -> SfuResult<()>;
    async fn update_layer_hint(&self, node_id: &NodeId, subscriber_id: &PeerId,
        track_id: &TrackId, new_layer: LayerConfig) -> SfuResult<()>;
}

/// The Subscription Engine — decides which tracks each participant receives.
/// Driven by Raft commit events — zero propagation delay.
pub struct SubscriptionEngine {
    state_store:   Arc<dyn ClusterStateStore>,
    policy_client: Arc<PolicyClient>,
    relay_manager: Arc<dyn RelayManagerApi>,
    // TODO: SFU node control client pool
    // TODO: Trigger batch window (5 ms)
    // TODO: Per-subscriber current plan cache
    // TODO: Relay demand matrix
}

#[async_trait::async_trait]
impl SubscriptionEngineApi for SubscriptionEngine {
    async fn recompute_subscriptions(&self, room_id: &RoomId,
        topology: &RoomTopology, trigger: SubscriptionTrigger) -> SfuResult<()> {
        // Step 1: Determine affected subscribers from trigger
        // Step 2: Call SubscriptionPolicy per subscriber
        // Step 3: Diff vs current plan
        // Step 4: Aggregate into per-node SubscriptionTables
        // Step 5: Push to SFU nodes (gRPC)
        // Step 6: Compute relay demand diff → open/close relay streams
        todo!("Implement recompute_subscriptions")
    }

    async fn update_layer_hint(&self, node_id: &NodeId, subscriber_id: &PeerId,
        track_id: &TrackId, new_layer: LayerConfig) -> SfuResult<()> {
        // TODO: Partial update — no relay changes
        todo!("Implement update_layer_hint")
    }
}
```

---

### 5.15 `main.rs` — Role Dispatch

```rust
// src/main.rs

use clap::Parser;

#[derive(Parser)]
#[command(name = "sfu-cluster", about = "Distributed SFU Cluster Platform")]
struct Cli {
    /// Role to run: gateway, node, control, full
    #[arg(long, default_value = "full")]
    role: String,

    /// Path to configuration file
    #[arg(long, default_value = "config/default.toml")]
    config: String,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();

    // TODO: let config = sfu_cluster::config::load(&cli.config)?;
    // TODO: sfu_cluster::metrics::init(&config.observability)?;
    // TODO: let state_store = sfu_cluster::state::init(&config).await?;
    // TODO: let policy_client = sfu_cluster::policy::client::PolicyClient::new(...).await?;

    match cli.role.as_str() {
        "gateway" => { todo!("Start Signal Gateway") }
        "node"    => { todo!("Start SFU Node (forwarding + relay + heartbeat)") }
        "control" => { todo!("Start Control Plane (RM + SE + NHM + Admin)") }
        "full"    => { todo!("Start all roles (dev mode)") }
        _         => { eprintln!("Unknown role: {}", cli.role); std::process::exit(1); }
    }

    Ok(())
}
```

---

### 5.16 `bin/policy_executor.rs` — Policy Executor Binary

```rust
// src/bin/policy_executor.rs

use clap::Parser;

#[derive(Parser)]
#[command(name = "policy-executor", about = "Policy Executor for SFU Cluster")]
struct Cli {
    #[arg(long, default_value = "127.0.0.1:50051")]
    listen: String,
    #[arg(long, default_value = "config/default.toml")]
    config: String,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();

    // TODO: Load config, init default policies
    // TODO: Start tonic gRPC server implementing PolicyService
    // TODO: Panic recovery (catch_unwind) per handler
    println!("Policy Executor listening on {}", cli.listen);
    todo!("Implement policy executor")
}
```

---

## 6. Design Rationale

### Why Single Crate with Modules?

| Decision | Rationale |
|----------|-----------|
| **Single crate** | Simpler build, single `Cargo.toml`, faster iteration. Avoids the overhead of managing 12 separate crate versions and inter-crate dependency resolution. |
| **Modules mirror the documented components** | Each top-level module (`forwarding`, `relay`, `control`, `state`, `policy`, `gateway`, `admin`) maps 1:1 to a C3 component from the architecture doc. |
| **`types` is imported by everything** | Zero-logic foundation. All domain types and error types in one place. |
| **`forwarding` must not import `control` or `state`** | Enforced by code review convention. The RTP hot path must never depend on control plane logic. |
| **Two binaries via `[[bin]]`** | `sfu-cluster` (main) and `policy-executor` (isolated process, documented design decision D4). Both share the same library code. |
| **Sub-modules for complex components** | `control::room_manager::*`, `control::subscription_engine::*`, `state::raft::*`, `state::gossip::*` — engineers work on leaf files without conflicts. |

### Module Import Rules (enforced by code review)

```
types     → (no internal imports)
proto     → types
config    → types
metrics   → types
state     → types, proto
forwarding → types, metrics                          ← MUST NOT import control, state, policy
relay      → types, metrics                          ← MUST NOT import control
policy     → types, proto                            ← MUST NOT import control, state
control    → types, proto, state, policy, forwarding (table types only), relay (trait only)
gateway    → types, proto, control
admin      → types, proto, control, state
```

> **Critical rule:** `forwarding` and `relay` never import `control`, `state`, or `policy`. This is the compile-equivalent of the core invariant: *the hot path never blocks on control plane decisions.*

### Parallel Work Assignment

| Engineer | Modules | Phase |
|----------|---------|-------|
| **E1** (Data Plane) | `forwarding/`, `relay/` | Phase 0 → 2 |
| **E2** (Control Plane) | `control/room_manager/`, `control/subscription_engine/`, `control/health/` | Phase 1 → 3 |
| **E3** (State & Infra) | `state/`, `config/`, `metrics/` | Phase 0 → 1 |
| **E4** (Gateway & API) | `gateway/`, `admin/`, `proto/` | Phase 0 → 1 |
| **E5** (Policy) | `policy/`, `bin/policy_executor.rs` | Phase 1 → 4 |

All engineers share `types/` — changes there are reviewed by the team lead.

---

## Verification Plan

### Automated Tests

```bash
# Full build
cargo build

# Unit tests (all modules)
cargo test

# Lint
cargo clippy -- -D warnings
```

### Manual Verification

- Build compiles with zero warnings on `stable` Rust
- `forwarding/` files contain no `use crate::control` or `use crate::state`
- `relay/` files contain no `use crate::control`
- Each module's public API matches the interfaces in Section 4
- Both binaries (`sfu-cluster`, `policy-executor`) compile
