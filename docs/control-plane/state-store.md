# SFU Cluster — Cluster State Store

> **Related:** [architecture.md](../architecture.md) · [control-plane/room-manager.md](./room-manager.md)
> **Version:** 0.1 (Draft)

This document specifies the two-tier cluster state architecture: what data lives where, why the consistency model is split, all key namespaces and schemas, write/read paths, TTLs, and failure behaviors for each tier.

---

## Table of Contents

1. [Why Two Tiers](#why-two-tiers)
2. [Tier Overview](#tier-overview)
3. [Strong Tier (Raft)](#strong-tier-raft)
4. [Hot Tier (Gossip)](#hot-tier-gossip)
5. [Key Namespaces and Schemas](#key-namespaces-and-schemas)
6. [Write Paths](#write-paths)
7. [Read Paths](#read-paths)
8. [Consistency Boundaries](#consistency-boundaries)
9. [Failure Modes](#failure-modes)
10. [Cache Invalidation and TTL](#cache-invalidation-and-ttl)

---

## Why Two Tiers

A pure Raft store for all cluster state would create a bottleneck:

| Problem | Impact |
|---|---|
| Raft reads require quorum round-trip | +10–50 ms per read under typical WAN latency |
| Every SFU heartbeat + sub table check hits Raft leader | Leader becomes CPU bottleneck at scale |
| Raft unavailable during leader election (~300 ms) | Media reads stall |

A pure gossip store for all state would lose correctness:

| Problem | Impact |
|---|---|
| Gossip is eventually consistent | Two control plane instances could simultaneously place a participant on different nodes |
| Gossip cannot enforce single-writer | Split-brain room ownership is possible |
| Gossip has no total order | Cannot reconstruct causal sequence of events |

**Solution:** Use each tier for what it is good at.

```mermaid
flowchart LR
    subgraph Writes["Writes (CP)"]
        W1["Room placement\nassignment"]
        W2["Node failure\ndeclaration"]
        W3["Node registration\nderegistration"]
        W4["Room creation\ndestruction"]
    end

    subgraph Reads["Reads (AP)"]
        R1["Room topology\n(who is where)"]
        R2["Node capacity\n(load, streams)"]
        R3["Relay graph\n(active relay edges)"]
        R4["Subscription plan\nversion check"]
    end

    Writes --> RAFT["Raft Strong Tier\nLinearizable writes\n~5–20 ms"]
    Reads --> GOSSIP["Gossip Hot Tier\nEventually consistent\n~100 ms max staleness\n< 1 ms read latency"]
    RAFT -- "propagated to" --> GOSSIP
```

---

## Tier Overview

| Property | Strong Tier (Raft) | Hot Tier (Gossip) |
|---|---|---|
| Consistency | Linearizable (CP) | Eventual (AP) |
| Read latency | 5–50 ms (quorum round-trip) | < 1 ms (local cache) |
| Write latency | 5–50 ms | Propagates within ~100 ms |
| Leader dependency | Yes (election blocks writes ~300 ms) | No (leaderless) |
| Used for | Writes that must be globally agreed upon | Fast reads for forwarding decisions |
| Technology | `openraft` crate | SWIM gossip with anti-entropy |
| Data volume | Small (only placement decisions + failures) | Larger (live topology + capacity) |
| Failure behavior | Blocks writes during leader election | Always readable (last known state) |

---

## Strong Tier (Raft)

### What Lives Here

Only data that requires **global agreement** and **total ordering**:

| Namespace | Description |
|---|---|
| `room/placement/{room_id}` | Which nodes host which participants for this room |
| `node/registry/{node_id}` | Node registration: address, region, DC, capabilities |
| `node/failure/{node_id}` | Authoritative failure record, timestamp, rooms affected |
| `room/meta/{room_id}` | Room configuration (capacity, placement strategy) |
| `cluster/schema_version` | Config schema version for rolling upgrades |

### Raft Group Configuration

- **3 or 5 nodes** (odd, for quorum tolerance)
- Located on Control Plane hosts (not SFU nodes)
- One Raft group for the entire cluster (metadata volume is small — no sharding needed in v1)
- Leader lease reads allowed for lower latency on reads that can tolerate bounded staleness

### State Machine Entries

Each Raft log entry is a typed command:

```
RaftCommand {
    PlaceParticipant {
        room_id:   RoomId,
        peer_id:   PeerId,
        node_id:   NodeId,
        version:   u64,          // monotonically increasing per-room
    }
    EvictParticipant {
        room_id: RoomId,
        peer_id: PeerId,
    }
    RegisterNode {
        node_id:        NodeId,
        advertise_addr: SocketAddr,
        region:         String,
        data_center:    String,
    }
    DeregisterNode { node_id: NodeId }
    DeclareNodeFailed {
        node_id:      NodeId,
        detected_at:  Timestamp,
        rooms_affected: Vec<RoomId>,
    }
    CreateRoom {
        room_id: RoomId,
        config:  RoomConfig,
    }
    DestroyRoom { room_id: RoomId }
}
```

---

## Hot Tier (Gossip)

### What Lives Here

Live, frequently-changing data that must be read quickly — staleness of up to 100 ms is acceptable:

| Namespace | Description | Source | TTL |
|---|---|---|---|
| `node/capacity/{node_id}` | CPU load, egress bandwidth, active stream count, active room count | SFU node heartbeat (every 1 s) | 5 s |
| `node/health/{node_id}` | Health state: Alive / Suspect / Dead | SWIM probe outcome | 5 s |
| `room/topology/{room_id}` | Full RoomTopology: participants, node groups, relay graph, version | Control plane after every Raft write | 30 s |
| `relay/graph/{node_id}` | Active outbound relay streams: (peer_node, ssrc) list | SFU node Relay Manager (every 5 s) | 15 s |
| `subscription/version/{node_id}` | Current SubscriptionTable version number per SFU node | SFU node (after each table swap) | 10 s |

### Gossip Protocol

- **Protocol:** SWIM (Scalable Weakly-consistent Infection-style Membership)
- **Anti-entropy:** Periodic full state exchange between random peer pairs to handle message loss
- **Fanout:** Each node gossips to `fanout=3` random peers per round (configurable)
- **Propagation:** O(log N) rounds for a message to reach all nodes; ~1–3 s for 50+node cluster
- **Conflict resolution:** Last-write-wins on `(key, version)` — higher version wins; ties broken by timestamp

### Hot Tier Data Model

Each gossip entry is a versioned key-value record:

```
GossipEntry {
    key:        String,         // namespaced key (see above)
    value:      Bytes,          // serialized protobuf
    version:    u64,            // monotonically increasing per key
    expires_at: Timestamp,      // wall-clock TTL; expired entries are GC'd
    origin:     NodeId,         // who originally wrote this entry
}
```

---

## Key Namespaces and Schemas

### `room/placement/{room_id}` (Strong Tier)

```protobuf
message RoomPlacement {
    string room_id = 1;
    repeated ParticipantPlacement participants = 2;
    uint64 version = 3;
    google.protobuf.Timestamp updated_at = 4;
}

message ParticipantPlacement {
    string peer_id = 1;
    string node_id = 2;
    PeerState state = 3;  // CONNECTING | ACTIVE | MIGRATING | LEAVING
}
```

### `room/topology/{room_id}` (Hot Tier)

```protobuf
message RoomTopology {
    string room_id = 1;
    repeated ParticipantState participants = 2;
    repeated RelayEdge relay_graph = 3;
    uint64 version = 4;
    google.protobuf.Timestamp snapshot_at = 5;
}

message ParticipantState {
    string peer_id = 1;
    string node_id = 2;
    repeated TrackInfo publisher_tracks = 3;
    repeated string subscribed_track_ids = 4;
    PeerState state = 5;
    int64 joined_at_unix_ms = 6;
}

message RelayEdge {
    string from_node = 1;
    string to_node = 2;
    repeated uint32 ssrcs = 3;  // SSRCs being relayed on this edge
}
```

### `node/capacity/{node_id}` (Hot Tier)

```protobuf
message NodeCapacity {
    string node_id = 1;
    string region = 2;
    string data_center = 3;
    float cpu_load_pct = 4;
    uint32 active_streams = 5;
    float egress_bandwidth_gbps = 6;
    uint32 active_rooms = 7;
    uint32 active_peers = 8;
    NodeHealth health = 9;  // ALIVE | SUSPECT | DEAD
    int64 reported_at_unix_ms = 10;
}
```

### `node/failure/{node_id}` (Strong Tier)

```protobuf
message NodeFailureRecord {
    string node_id = 1;
    int64 detected_at_unix_ms = 2;
    string declared_by = 3;         // which NHM instance declared it
    repeated string rooms_affected = 4;
    FailureReason reason = 5;       // HEARTBEAT_TIMEOUT | NETWORK_PARTITION | MANUAL_DRAIN
}
```

---

## Write Paths

### Room Placement Write

```mermaid
sequenceDiagram
    participant RM  as Room Manager
    participant PE  as Policy Executor
    participant RF  as Raft Leader
    participant GS  as Gossip Layer

    RM->>PE: EvaluatePlacement(...)
    PE-->>RM: PlacementDecision {node=SFU-2}

    RM->>RF: AppendLog(PlaceParticipant{room, peer, node=SFU-2})
    Note over RF: Quorum write (replicated to 2/3+ Raft nodes)
    RF-->>RM: OK (log committed, version=N)

    RF->>RF: Apply to state machine → update room/placement/room-123
    RF->>GS: Propagate updated room/topology/room-123 to gossip
    Note over GS: Gossip propagates to all nodes within ~100ms
```

### Node Failure Write

```mermaid
sequenceDiagram
    participant NHM as Node Health Monitor
    participant RF  as Raft Leader
    participant RM  as Room Manager

    NHM->>RF: AppendLog(DeclareNodeFailed{node=SFU-1, ...})
    Note over RF: Quorum write
    RF-->>NHM: OK
    RF->>RM: Apply: NodeFailed(SFU-1)
    RM->>RM: Begin migration for SFU-1's rooms
```

### Capacity Update Write (Gossip Only)

```mermaid
sequenceDiagram
    participant SN  as SFU Node
    participant GS  as Gossip Layer (local)
    participant GP  as Gossip Peers

    loop Every 1s
        SN->>GS: UpdateEntry(node/capacity/sfu-1, NodeCapacity{cpu=72%, streams=340})
        GS->>GP: Gossip to 3 random peers
        Note over GP: Propagates O(log N) rounds
    end
```

No Raft involved. Capacity data is AP — a 100 ms stale reading that places a participant on a node that's slightly more loaded than expected is acceptable.

---

## Read Paths

### Control Plane Reads Room Topology

```mermaid
flowchart LR
    RM["Room Manager"] -->|"Read hot tier\n(local gossip cache, < 1ms)"| GT["GossipTier.get(\nroom/topology/room-123)"]
    GT --> HIT{"Cache hit?"}
    HIT -- "Yes, not expired" --> DATA["Return RoomTopology"]
    HIT -- "No or expired" --> RAFT["Read from Raft\n(store.get with leader_consistency)"]
    RAFT --> REPOP["Repopulate gossip cache"]
    REPOP --> DATA
```

Cache miss rate depends on TTL and update frequency. In steady state (active room), the room topology is refreshed every placement write. TTL = 30 s. Cache miss rate is very low for active rooms.

### SFU Node Reads Node Capacity for Placement

The Policy Executor receives a `ClusterSnapshot` (a full list of `NodeCapacity` records) as part of every `EvaluatePlacement` call. This snapshot is assembled by the Control Plane from the gossip hot tier before calling the Policy Executor. The SFU nodes themselves do not read the state store directly.

### Control Plane Internal Read Strategy

The Control Plane (Room Manager, Subscription Engine, Node Health Monitor) does **not** read from the gossip hot tier for its own decision logic. Instead, it maintains an **in-memory mirror of the committed Raft state** — updated synchronously whenever the Raft state machine applies a log entry.

| Reader | Read Source | Rationale |
|---|---|---|
| **Room Manager** | In-memory Raft mirror | Placement decisions require the exact committed topology; ~100 ms gossip propagation delay is unacceptable |
| **Subscription Engine** | Topology pushed at Raft commit time (in-process) | SE is triggered by Raft commit events and receives the topology object directly — never reads gossip |
| **Node Health Monitor** | SWIM gossip for detection; Raft write for authoritative record | Gossip for fast detection; Raft for the durable failure declaration |
| **SFU Nodes** | Gossip hot tier | Nodes need low-latency eventual reads; they never make placement decisions |
| **Policy Executor** | `ClusterSnapshot` assembled from gossip | Capacity scoring tolerates ≤ 5 s staleness; mitigated by the Room Manager's pre-Raft capacity check |

Gossip is a **read optimization for external consumers** (SFU nodes, monitoring), not a correctness dependency for the Control Plane itself.

---

## Consistency Boundaries

| Operation | Consistency Required | Tier Used | Reason |
|---|---|---|---|
| Place new participant | **Linearizable write** | Raft strong tier | Two control planes must not place the same peer on different nodes simultaneously |
| Read room topology for subscription computation | **Eventual (< 100 ms staleness)** | Gossip hot tier | Subscription plans can tolerate brief staleness; control plane re-evaluates shortly anyway |
| Read node capacity for placement scoring | **Eventual (< 5 s staleness)** | Gossip hot tier | Policy heuristics are robust to slightly stale capacity readings |
| Declare node failed | **Linearizable write** | Raft strong tier | Failure declaration must be seen by all control plane instances simultaneously |
| Read active relay graph | **Eventual** | Gossip hot tier | Relay teardown is eventually consistent — temporary extra relay bandwidth is acceptable |
| Check subscription table version | **Eventual** | Gossip hot tier | Control plane uses this for monitoring only; actual version is authoritative on the SFU node |

---

## Failure Modes

### Raft Leader Unavailable

| Duration | Behavior |
|---|---|
| 0–300 ms | Leader election in progress; Raft writes block |
| > 300 ms | New leader elected; writes resume |
| During election | Room joins **blocked** (new join requires Raft write); existing participants unaffected |
| Control plane response | Queue join requests up to 500 ms; return `503 Service Unavailable` after timeout |

**SFU nodes are unaffected** — they continue serving existing participants using their local Subscription Table and gossip hot tier.

### Gossip Partition

| Scenario | Behavior |
|---|---|
| Some nodes cannot gossip with others | Each partition sees a stale view of the other partition's topology |
| Placement decisions during partition | Raft quorum is still reachable (Raft and gossip are independent); placements are consistent |
| Staleness | Gossip TTL = 5 s for node capacity; 30 s for room topology — entries expire and are treated as "unknown" |
| Recovery | When partition heals, anti-entropy exchange reconciles state within O(log N) rounds |

### Full Raft Group Failure (> quorum nodes down)

| Behavior |
|---|
| All Raft writes blocked |
| Existing rooms continue — SFU nodes use last known Subscription Tables |
| No new rooms can be created |
| No placement decisions can be made |
| Recovery: restore quorum; Raft re-elects leader; state is durably recovered from log |

### Combined Failure: Gossip Stale + Raft Unavailable

This scenario occurs when the Raft leader is in election AND gossip propagation is lagging (e.g. a network partition affects both Raft replication and gossip fanout simultaneously).

| Behavior | Reason |
|---|---|
| New joins **blocked** | No Raft writes possible; same as Raft-only failure |
| Existing participants **unaffected** | SFU nodes serve existing sessions from local Subscription Tables |
| Subscription recomputes **paused** | SE is triggered by Raft commit events; no commits → no triggers fire → gossip staleness is irrelevant |
| SFU node gossip reads **may be stale** | Stale capacity/topology reads on SFU nodes are acceptable per consistency boundaries; no new placements are occurring anyway |
| Recovery | Raft elects new leader + gossip anti-entropy reconciles simultaneously |

**Key insight:** Because the Subscription Engine is driven by Raft commit events (not gossip polls), gossip staleness during a Raft outage cannot cause incorrect subscription plans. No topology changes are committed during the outage — there is nothing to recompute.

---

## Cache Invalidation and TTL

TTLs are not the primary invalidation mechanism — **push-on-change** is:

| Event | Action |
|---|---|
| Participant placed (Raft write committed) | Control Plane immediately gossips updated `room/topology/{room_id}` |
| Participant leaves | Same |
| SFU heartbeat (every 1 s) | SFU node gossips updated `node/capacity/{node_id}` |
| Node declared failed | Gossip immediately updated to `node/health=DEAD` by NHM |
| Relay stream opened/closed | SFU Relay Manager gossips updated `relay/graph/{node_id}` |

TTLs serve as a **safety net** for missed gossip messages. An entry that has not been refreshed within its TTL is treated as stale and removed from the local cache (triggering a Raft fallback read if needed).

| Key Namespace | Push-on-change | TTL fallback |
|---|---|---|
| `room/topology/{room_id}` | Yes (after every Raft placement write) | 30 s |
| `node/capacity/{node_id}` | Yes (SFU heartbeat every 1 s) | 5 s |
| `node/health/{node_id}` | Yes (SWIM probe outcome) | 5 s |
| `relay/graph/{node_id}` | Yes (Relay Manager on stream open/close) | 15 s |
| `subscription/version/{node_id}` | Yes (SFU node after each table swap) | 10 s |
