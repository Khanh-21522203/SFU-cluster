# SFU Cluster — Policy Customization Framework

> **Related:** [architecture.md](../architecture.md) · [components.md](../components.md)
> **Version:** 0.1 (Draft)

This document defines the complete policy customization surface for the SFU Cluster Platform. Engineers write policy implementations against the interfaces defined here — **nothing outside this document is a policy surface**.

---

## Table of Contents

1. [Design Philosophy](#design-philosophy)
2. [Fixed vs. Customizable Surface](#fixed-vs-customizable-surface)
3. [Policy Executor Architecture](#policy-executor-architecture)
4. [PolicyContext — Shared Input](#policycontext--shared-input)
5. [Policy Trait Reference](#policy-trait-reference)
   - [PlacementPolicy](#placementpolicy)
   - [SubscriptionPolicy](#subscriptionpolicy)
   - [LayerHintPolicy](#layerhintpolicy)
   - [RebalancingPolicy](#rebalancingpolicy)
   - [CascadeRoutingPolicy](#cascaderoutingpolicy)
   - [EvictionPolicy](#evictionpolicy)
6. [Default Implementations](#default-implementations)
7. [Isolation and Timeout Model](#isolation-and-timeout-model)
8. [Observability Hooks](#observability-hooks)
9. [Writing and Deploying a Policy](#writing-and-deploying-a-policy)

---

## Design Philosophy

The platform enforces a hard line between **what is fixed** and **what is customizable**:

> **Fixed:** anything on the media forwarding hot path — packet timing, SRTP, NACK, SSRC rewriting, simulcast gating, TWCC feedback.
>
> **Customizable:** routing decisions — which node, which tracks, which relay path, when to rebalance, who to evict.

This separation exists because:

1. **Media path bugs have immediate, user-visible impact.** A 50 ms policy timeout is acceptable for a placement decision. A 50 ms stall in the forwarding loop means audio dropouts.
2. **Policy bugs must be contained.** A panic in a policy function must not crash the SFU node or the control plane.
3. **Products have different needs.** A video call product and a live-streaming product need fundamentally different subscription and placement strategies.

### The Contract

Every policy function must satisfy:
- **Pure:** given the same inputs, returns a deterministic output (or a valid non-deterministic choice)
- **No I/O:** policies do not make network calls, read files, or call external services
- **No shared mutable state across calls:** policy instances may hold read-only configuration; they must not accumulate mutable state that affects future calls in order-dependent ways
- **Deadline-safe:** execution completes within 50 ms; the framework cancels and falls back if not

---

## Fixed vs. Customizable Surface

```
┌──────────────────────────────────────────────────────┐
│  FIXED (platform team owns)                          │
│                                                      │
│  ■ SRTP encrypt / decrypt                            │
│  ■ DTLS state machine                                │
│  ■ ICE connectivity checks                           │
│  ■ NACK buffer + retransmission                      │
│  ■ PLI / FIR generation timing                       │
│  ■ TWCC feedback aggregation + sending               │
│  ■ Subscription Table RCU swap mechanism             │
│  ■ SSRC rewriting for subscriber stability           │
│  ■ Simulcast layer gating (final enforcement)        │
│  ■ Inter-SFU QUIC connection management              │
│  ■ Relay stream framing + SSRC passthrough           │
│  ■ Maximum relay depth enforcement (2 hops)          │
│  ■ Node heartbeat protocol                           │
│  ■ SWIM gossip mechanics                             │
│  ■ Raft log replication                              │
└──────────────────────────────────────────────────────┘

┌──────────────────────────────────────────────────────┐
│  CUSTOMIZABLE (product engineers own)                │
│                                                      │
│  ☑ PlacementPolicy      — which SFU node for a peer │
│  ☑ SubscriptionPolicy   — which tracks to receive   │
│  ☑ LayerHintPolicy      — simulcast layer preference │
│  ☑ RebalancingPolicy    — when + who to migrate      │
│  ☑ CascadeRoutingPolicy — relay path selection       │
│  ☑ EvictionPolicy       — eviction priority order    │
└──────────────────────────────────────────────────────┘
```

---

## Policy Executor Architecture

```mermaid
flowchart TB
    subgraph CtrlPlane["Control Plane (sfu-cluster binary)"]
        RM["Room Manager"]
        SE["Subscription Engine"]
        NHM["Node Health Monitor"]

        RM -- "EvaluatePlacement\n(gRPC, 50ms deadline)" --> PE_CLIENT
        SE -- "ComputeSubscriptions\n(gRPC, 50ms deadline)" --> PE_CLIENT
        NHM -- "EvaluateRebalancing\n(gRPC, 50ms deadline)" --> PE_CLIENT

        PE_CLIENT["PolicyExecutor gRPC Client\n(connection pool, retry=0)"]
    end

    subgraph Executor["Policy Executor Process (separate binary)"]
        PE_SERVER["gRPC Server\n(listens on loopback or Unix socket)"]
        DISPATCH["Policy Dispatcher"]

        PE_SERVER --> DISPATCH

        DISPATCH --> PP["PlacementPolicy impl"]
        DISPATCH --> SP["SubscriptionPolicy impl"]
        DISPATCH --> LP["LayerHintPolicy impl"]
        DISPATCH --> RP["RebalancingPolicy impl"]
        DISPATCH --> CP["CascadeRoutingPolicy impl"]
        DISPATCH --> EP["EvictionPolicy impl"]
    end

    PE_CLIENT <-- "gRPC (loopback)" --> PE_SERVER
```

The Policy Executor is a **separate Unix process**. This boundary:
- Prevents policy panics from crashing the control plane
- Allows hot-reload by restarting only the executor
- Allows policies to be written in any language (gRPC interface)
- Limits policy access to only what is passed in the request (no filesystem, no network)

---

## PolicyContext — Shared Input

Every policy call receives a `PolicyContext` struct. This is assembled by the control plane before calling the Policy Executor. All inputs are **immutable and self-contained** — no callbacks, no external lookups.

```protobuf
message PolicyContext {
    ClusterSnapshot cluster    = 1;
    RoomState       room       = 2;  // current state of the room (if applicable)
    PolicyConfig    config     = 3;  // static policy configuration (from TOML)
    int64           timestamp_unix_ms = 4;
}

message ClusterSnapshot {
    repeated NodeCapacity nodes = 1;
}

message NodeCapacity {
    string node_id              = 1;
    string region               = 2;
    string data_center          = 3;
    float  cpu_load_pct         = 4;
    uint32 active_streams       = 5;
    float  egress_bandwidth_gbps = 6;
    uint32 active_rooms         = 7;
    uint32 active_peers         = 8;
    NodeHealth health           = 9;  // ALIVE | SUSPECT | DEAD
    float  estimated_rtt_ms     = 10; // RTT from calling peer's region to this node (if known)
}

enum NodeHealth { ALIVE = 0; SUSPECT = 1; DEAD = 2; }

message RoomState {
    string room_id                = 1;
    RoomConfig config             = 2;
    repeated ParticipantInfo participants = 3;
    repeated RelayEdge relay_edges = 4;
    uint64 version                = 5;
}

message ParticipantInfo {
    string peer_id                  = 1;
    string node_id                  = 2;
    repeated TrackInfo publisher_tracks = 3;
    PeerState state                 = 4;
    string region                   = 5;  // estimated from IP
    int64  joined_at_unix_ms        = 6;
    bool   is_idle                  = 7;  // has not published in > 10s
}

message TrackInfo {
    string track_id    = 1;
    MediaKind kind     = 2;  // AUDIO | VIDEO
    uint32 ssrc        = 3;
    uint32 bitrate_kbps = 4;
    repeated SimulcastLayer available_layers = 5;
}

enum MediaKind { AUDIO = 0; VIDEO = 1; }

message SimulcastLayer {
    uint32 spatial_layer  = 1;  // 0=low, 1=medium, 2=high
    uint32 temporal_layer = 2;
    uint32 bitrate_kbps   = 3;
}

message PolicyConfig {
    map<string, string> values = 1;  // free-form key-value from TOML [policy] section
}
```

---

## Policy Trait Reference

### PlacementPolicy

Called when a new participant joins a room to decide which SFU node they should be placed on.

**When called:** On `ParticipantJoin`, after reading the current `RoomTopology` and `ClusterSnapshot`.

**Inputs:**

```protobuf
message PlacementRequest {
    PolicyContext context = 1;
    PeerInfo      peer    = 2;  // joining peer
}

message PeerInfo {
    string peer_id = 1;
    string region  = 2;   // estimated from IP or explicit from client
    MediaKind publishing = 3;  // AUDIO | VIDEO | NONE (subscribe-only)
}
```

**Output:**

```protobuf
message PlacementDecision {
    string node_id        = 1;  // must be ALIVE in ClusterSnapshot
    string reason         = 2;  // human-readable placement rationale (for audit log)
    PlacementReason code  = 3;
}

enum PlacementReason {
    CO_LOCATION     = 0;  // placed with existing room participants
    GEO_PROXIMITY   = 1;  // closest node to joining peer's region
    LOAD_BALANCE    = 2;  // lowest loaded node
    POLICY_CUSTOM   = 3;  // custom policy logic
}
```

**Contract:**
- `node_id` must appear in `context.cluster.nodes` with `health = ALIVE`
- If no valid node is available, return a gRPC error; control plane returns 503 to the client

**Example scoring approach:**

```
Score(node) =
    weight_load  × (1 - node.cpu_load_pct / 100)
  + weight_coloc × (participants_on_node(room) / total_participants(room))
  + weight_geo   × (1 / (estimated_rtt_ms(peer.region, node.region) + 1))
```

---

### SubscriptionPolicy

Computes which publisher tracks a subscriber should receive and at what quality configuration.

**When called:** On participant join, on participant leave, on new track published, on manual subscription change.

**Inputs:**

```protobuf
message SubscriptionRequest {
    PolicyContext context    = 1;
    string        subscriber_id = 2;
}
```

**Output:**

```protobuf
message SubscriptionPlan {
    repeated SubscriptionEntry entries = 1;
}

message SubscriptionEntry {
    string track_id             = 1;
    string publisher_id         = 2;
    bool   active               = 3;
    SimulcastLayer max_layer    = 4;  // maximum layer to receive
    uint32 priority             = 5;  // higher = more important when bandwidth is limited
}
```

**Contract:**
- May return an empty plan (subscribe to nothing) — valid for subscribe-only peers not yet interested in any track
- `track_id` must reference a track from `context.room.participants[*].publisher_tracks[*]`
- Platform enforces relay establishment/teardown based on this plan — policy must not establish relays directly

**Common patterns:**

| Room type | Strategy |
|---|---|
| Video call (≤ 8 peers) | Subscribe to all peers' audio + video; return all tracks active |
| Classroom (1 presenter, N students) | Students subscribe to presenter only; presenter subscribes to all raised-hand students |
| Live streaming (1 publisher, N viewers) | Viewers subscribe to publisher audio + video only |
| Active speaker | Subscribe to last N active speakers; update on speaker change events |

---

### LayerHintPolicy

Recommends a simulcast layer for a specific subscriber receiving a specific publisher's track. This is **advisory** — the data plane may choose a lower layer if network conditions dictate.

**When called:** When a subscriber's estimated bandwidth changes significantly (> 10%), when a new publisher track is subscribed to, when the subscriber's priority changes.

**Inputs:**

```protobuf
message LayerHintRequest {
    PolicyContext context              = 1;
    string        subscriber_id        = 2;
    string        track_id             = 3;
    uint32        available_bandwidth_kbps = 4;  // current BWE from TWCC / REMB
}
```

**Output:**

```protobuf
message LayerHintResponse {
    SimulcastLayer recommended_layer = 1;
}
```

**Contract:**
- Return a `SimulcastLayer` from the track's `available_layers` list
- The data plane ensures the recommended layer is not exceeded
- The data plane may enforce a lower layer than recommended if BWE feedback demands it

---

### RebalancingPolicy

Evaluated periodically and on capacity threshold crossings. Decides whether rebalancing is needed and which participants are migration candidates.

**When called:** On Node Health Monitor trigger (CPU threshold crossed, bandwidth saturated) or on a configured periodic interval (default: every 60 s).

**Inputs:**

```protobuf
message RebalancingEvalRequest {
    PolicyContext context       = 1;
    string        trigger_node  = 2;  // node that triggered the evaluation
    RebalancingTrigger trigger  = 3;
}

enum RebalancingTrigger {
    CPU_THRESHOLD      = 0;
    BANDWIDTH_SATURATED = 1;
    PERIODIC_EVAL      = 2;
    MANUAL             = 3;
}
```

**Output:**

```protobuf
message RebalancingDecision {
    bool                     should_rebalance = 1;
    repeated MigrationRequest migrations      = 2;
    string                   reason           = 3;
}

message MigrationRequest {
    string peer_id      = 1;
    string from_node    = 2;
    string to_node      = 3;
    string reason       = 4;
}
```

**Contract:**
- `migrations` must not exceed 20% of the `trigger_node`'s active peers (enforced by platform even if policy returns more)
- All `to_node` entries must be `ALIVE` nodes with sufficient remaining capacity
- Prefer idle peers (audio-only, no active video publish) as migration candidates

---

### CascadeRoutingPolicy

Selects the relay path between a publisher's node and a subscriber's node when they differ.

**When called:** When the Subscription Engine determines a new relay is required between two nodes.

**Inputs:**

```protobuf
message CascadePathRequest {
    PolicyContext context         = 1;
    string        publisher_node  = 2;
    string        subscriber_node = 3;
}
```

**Output:**

```protobuf
message RelayPath {
    repeated string hops = 1;
    // hops[0] = publisher_node, hops[last] = subscriber_node
    // Intermediate hops (if any) are relay-only nodes
    // Platform enforces: len(hops) <= 3 (max 2 hops between publisher and subscriber)
    string reason = 2;
}
```

**Contract:**
- `hops` must start with `publisher_node` and end with `subscriber_node`
- `len(hops) <= 3` — platform will reject paths with more than 2 intermediate hops
- All intermediate nodes must be `ALIVE` in `ClusterSnapshot`
- Default: `[publisher_node, subscriber_node]` (direct path)

**When to use a non-direct path:**
The direct path between publisher and subscriber is always preferred. An intermediate hop only makes sense if:
- The direct inter-node link has very high latency (e.g. cross-ocean)
- A hub node in an intermediate region has lower RTT to both endpoints

---

### EvictionPolicy

Ranks participants for eviction when a node is at capacity and a new participant must be placed there, or when the node is being drained.

**When called:** In two scenarios:
1. `PlacementPolicy` selected a node but it is at capacity — which peer should be evicted to make room?
2. Node drain: which peers should be migrated first?

**Inputs:**

```protobuf
message EvictionRequest {
    PolicyContext      context   = 1;
    string             node_id   = 2;
    repeated PeerStats peers     = 3;  // peers currently on node
}

message PeerStats {
    string peer_id          = 1;
    bool   is_idle          = 2;  // no active publish tracks > 10s
    bool   is_audio_only    = 3;
    uint32 publish_bitrate_kbps = 4;
    int64  joined_at_unix_ms = 5;
    string subscriber_count = 6;  // how many others subscribe to this peer
}
```

**Output:**

```protobuf
message EvictionRanking {
    repeated string peer_ids = 1;  // ordered: evict first to last
}
```

**Contract:**
- Return all peers in `EvictionRequest.peers` ranked; platform will evict only as many as needed
- Platform will not evict a peer if doing so would cause a room to violate its minimum participant guarantee (if configured)

**Default strategy:** Idle peers first, then audio-only, then lowest publish bitrate, then most recently joined.

---

## Default Implementations

The platform ships built-in defaults for all six policies. These are used when:
- No Policy Executor is configured
- The Policy Executor is unreachable and `fallback = builtin_default`

| Policy | Default Behavior |
|---|---|
| `PlacementPolicy` | Co-location if room size ≤ threshold; otherwise lowest CPU node in same region |
| `SubscriptionPolicy` | Subscribe to all tracks for rooms ≤ 8 participants; in larger rooms, subscribe to last 4 active speakers |
| `LayerHintPolicy` | Highest layer that fits within `available_bandwidth_kbps × 0.8` |
| `RebalancingPolicy` | Trigger if CPU > 85% for 30+ s; migrate 20% of peers sorted by idle status |
| `CascadeRoutingPolicy` | Always direct path (`[publisher_node, subscriber_node]`) |
| `EvictionPolicy` | Idle → audio-only → lowest bitrate → most recent join |

---

## Isolation and Timeout Model

```mermaid
sequenceDiagram
    participant CP  as Control Plane
    participant PC  as Policy gRPC Client
    participant PE  as Policy Executor

    CP->>PC: call EvaluatePlacement(request)
    PC->>PE: gRPC call with 50ms deadline

    alt Policy responds within 50ms
        PE-->>PC: PlacementDecision
        PC-->>CP: Use decision
    else Policy exceeds 50ms
        PC-->>CP: Timeout
        CP->>CP: Use last_good_result or builtin_default
        CP->>CP: Increment policy_timeout_total metric
    else Policy Executor unreachable
        PC-->>CP: Connection refused / stream error
        CP->>CP: Use builtin_default
        CP->>CP: Log alert: "Policy Executor unreachable"
    else Policy panics (caught by executor)
        PE-->>PC: gRPC status: INTERNAL
        CP->>CP: Use builtin_default
        CP->>CP: Increment policy_panic_total metric
    end
```

**Fallback priority:**
1. `last_good` — last result returned by the same policy type within the last 30 s
2. `builtin_default` — platform's built-in safe default implementation

Configurable per policy type in `[policy_executor]` TOML section.

---

## Observability Hooks

Every policy call is automatically instrumented by the Policy gRPC Client — no policy code required:

| Signal | Type | Labels |
|---|---|---|
| `sfu_policy_call_duration_ms` | Histogram | `policy_type`, `outcome` (`success`/`timeout`/`error`/`fallback`) |
| `sfu_policy_fallback_total` | Counter | `policy_type`, `reason` (`timeout`/`executor_down`/`panic`) |
| `sfu_policy_timeout_total` | Counter | `policy_type` |
| `sfu_policy_decision_audit` | Sampled structured log | `policy_type`, `room_id`, `decision`, `latency_ms` |

Every policy call also emits an OpenTelemetry span:
- Span name: `policy.{placement|subscription|layer_hint|rebalancing|cascade_routing|eviction}`
- Attributes: `room_id`, `peer_id` (if applicable), `latency_ms`, `fallback_used`

The decision audit log (`sfu_policy_decision_audit`) samples 10% of calls by default (configurable) and records the full request + response as a structured JSON log line. This enables policy replay debugging — replaying historical inputs through a new policy implementation to see how decisions would change.

---

## Writing and Deploying a Policy

### Step 1: Implement the gRPC Service

The Policy Executor binary must implement the `PolicyService` gRPC service:

```protobuf
service PolicyService {
    rpc EvaluatePlacement    (PlacementRequest)      returns (PlacementDecision);
    rpc ComputeSubscriptions (SubscriptionRequest)   returns (SubscriptionPlan);
    rpc RecommendLayer       (LayerHintRequest)      returns (LayerHintResponse);
    rpc EvaluateRebalancing  (RebalancingEvalRequest) returns (RebalancingDecision);
    rpc SelectCascadePath    (CascadePathRequest)    returns (RelayPath);
    rpc RankEvictions        (EvictionRequest)       returns (EvictionRanking);
}
```

Implement only the methods your product needs. Unimplemented methods should return `UNIMPLEMENTED` — the control plane will fall back to the built-in default.

### Step 2: Configure the Executor Endpoint

In the cluster `config.toml`:

```toml
[policy_executor]
endpoint        = "unix:///var/run/sfu-policy.sock"  # or "127.0.0.1:50051"
timeout_ms      = 50
fallback        = "last_good"   # or "builtin_default"
audit_sample_pct = 10
```

### Step 3: Deploy

The Policy Executor binary is deployed alongside the Control Plane binary (same machine or same pod). It is started independently. The Control Plane reconnects automatically if the executor restarts.

### Step 4: Hot Reload

To redeploy policy logic without downtime:

1. Start the new policy executor binary on a different socket/port
2. Update `policy_executor.endpoint` in config (hot-reload via `POST /policy/reload` admin API)
3. Control Plane reconnects to new executor; new calls use new logic
4. Stop old executor

During the switchover, in-flight calls on the old executor may timeout and fall back gracefully.
