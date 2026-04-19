# SFU Cluster — Room Manager

> **Related:** [architecture.md](../architecture.md) · [components.md](../components.md) · [state-store.md](./state-store.md)
> **Version:** 0.1 (Draft)

This document specifies the Room Manager: room lifecycle, participant placement, multi-node topology, cascade relay graph, migration mechanics, and failure recovery. The Room Manager is the highest-stakes control plane service — it decides where every participant lives.

---

## Table of Contents

1. [Responsibilities](#responsibilities)
2. [Room Lifecycle](#room-lifecycle)
3. [Participant State Machine](#participant-state-machine)
4. [Placement Decision Flow](#placement-decision-flow)
5. [Placement Strategies](#placement-strategies)
6. [Multi-Node Room Topology](#multi-node-room-topology)
7. [Cascade Relay Graph Construction](#cascade-relay-graph-construction)
8. [Migration Mechanics](#migration-mechanics)
9. [Node Failure Recovery](#node-failure-recovery)
10. [Trade-off Analysis](#trade-off-analysis)

---

## Responsibilities

The Room Manager owns:
- Room creation, configuration, and destruction
- Per-participant placement decisions (which SFU node)
- Room topology tracking (who is where, which relay edges exist)
- Participant migration coordination (rebalancing and failure recovery)
- Triggering Subscription Engine recomputes after topology changes

The Room Manager delegates:
- The placement algorithm → `PlacementPolicy` (Policy Executor)
- Which tracks to receive → Subscription Engine
- Relay path selection → `CascadeRoutingPolicy` (Policy Executor)

---

## Room Lifecycle

```mermaid
stateDiagram-v2
    [*] --> Empty : CreateRoom(room_id, config)
    Empty --> Active : First participant joins
    Active --> Active : Participants join / leave\n(count > 0)
    Active --> Draining : DestroyRoom() called while\nparticipants still present
    Draining --> Empty : All participants evicted
    Empty --> [*] : DestroyRoom() or idle GC (30 min)
```

### CreateRoom

```protobuf
message CreateRoomRequest {
    string     room_id = 1;            // caller-provided, must be globally unique
    RoomConfig config  = 2;
}

message RoomConfig {
    PlacementStrategy placement_strategy = 1; // CO_LOCATION | GEO_AWARE | POLICY
    uint32 co_location_threshold         = 2; // max peers before geo-aware kicks in (default: 8)
    uint32 max_participants              = 3; // 0 = unlimited
    uint32 jitter_buffer_ms             = 4; // 0 = disabled
    map<string, string> policy_hints    = 5; // passed to PolicyContext.config
}
```

CreateRoom writes a `CreateRoom` command to the Raft strong tier. The room then exists in the cluster state store and can accept participants.

### DestroyRoom

Destroys a room. If participants are still present, they are force-evicted (ICE restart signal sent to their clients). The room record is removed from the Raft store after all participant placement records are cleared.

### Idle GC

Rooms with no participants for > 30 minutes are automatically garbage-collected. The GC worker runs on the Control Plane every 5 minutes and writes `DestroyRoom` to Raft for idle rooms.

---

## Participant State Machine

```mermaid
stateDiagram-v2
    [*] --> Connecting : JoinRoom() accepted\nICE/DTLS in progress
    Connecting --> Active : DTLS handshake complete\nMedia flowing
    Active --> Migrating : Migration initiated\n(rebalancing or failure)
    Migrating --> Active : Migration complete\n(ICE restart done on new node)
    Active --> Leaving : LeaveRoom() or connection lost
    Migrating --> Leaving : Migration aborted\n(client disconnected during migration)
    Leaving --> [*] : Placement record removed
```

| State | Description |
|---|---|
| `Connecting` | ICE/DTLS in progress on the assigned SFU node. No media yet. |
| `Active` | Full media session. Publisher tracks registered. Subscriptions active. |
| `Migrating` | ICE restart in progress. Old node still forwarding; new node being prepared. |
| `Leaving` | Graceful or abrupt exit. Subscriptions being torn down. Relay streams being closed. |

---

## Placement Decision Flow

```mermaid
flowchart TB
    JOIN["ParticipantJoin(\nroom_id, peer_info)"] --> AUTH["Signal Gateway\nauthenticates + rate-limits"]
    AUTH --> GET_TOPO["Read RoomTopology\nfrom gossip hot tier\n(< 1ms)"]
    GET_TOPO --> GET_CAP["Read ClusterSnapshot\nfrom gossip hot tier\n(< 1ms)"]
    GET_CAP --> STRATEGY{"Placement strategy?"}

    STRATEGY -- CO_LOCATION --> CO["Force co-location:\nrequire same node as\nexisting participants"]
    STRATEGY -- GEO_AWARE --> GEO["Select node by\ngeo-proximity to peer"]
    STRATEGY -- POLICY --> PE["Call PlacementPolicy\n(Policy Executor, 50ms deadline)"]

    CO --> VALIDATE["Validate: node is ALIVE\nand has capacity"]
    GEO --> VALIDATE
    PE --> VALIDATE

    VALIDATE -- invalid --> FALLBACK["Fallback to builtin_default\nlowest-CPU ALIVE node"]
    VALIDATE -- valid --> RAFT_WRITE["Write PlaceParticipant\nto Raft strong tier"]
    FALLBACK --> RAFT_WRITE

    RAFT_WRITE --> INIT_ICE["Signal SFU Node:\nInitICE(peer_id, offer_sdp)"]
    INIT_ICE --> TRIG_SUBS["Trigger Subscription Engine:\nRecomputeSubscriptions(room)"]
    TRIG_SUBS --> GOSSIP_PROP["Raft state machine\npropagates to gossip hot tier\n(~100ms)"]
    GOSSIP_PROP --> RETURN["Return answer_sdp\nto Signal Gateway"]
```

### Capacity Check

Before accepting a placement decision from PlacementPolicy, the Room Manager validates the chosen node. This step is also the **stale-data defense for placement**: because the `ClusterSnapshot` passed to `PlacementPolicy` is assembled from the gossip hot tier (up to 5 s stale for node capacity data), the capacity check is the last gate before any Raft write is committed.

| Check | Condition | Action on failure |
|---|---|---|
| Node alive | `health == ALIVE` | Reject; retry with next candidate |
| CPU headroom | `cpu_load_pct < 90%` | Reject; retry with next candidate |
| Stream headroom | `active_streams < max_srtp_sessions × 0.9` | Reject; retry with next candidate |
| Room allowed on node | Node not in `deny_list` for this room | Reject |

If no valid node remains after validation, the Room Manager returns `503 Room Full` to the client.

> **v1 staleness note:** The capacity check in v1 re-reads from the gossip hot tier — the same source used for placement scoring. The 10% CPU headroom buffer (90% threshold) is intentionally sized to absorb the expected staleness window. In v2, the capacity check will issue a direct synchronous `CanAcceptPeer` RPC to the target SFU node for a fresh, authoritative answer before the Raft write, eliminating the stale-capacity placement risk entirely.

---

## Placement Strategies

### CO_LOCATION

All participants in the room are forced onto the same SFU node. Zero inter-node relay.

**Score function:** `∞` if node already hosts this room; `-∞` for all other nodes.

**Used when:** `room.config.placement_strategy == CO_LOCATION` OR room size ≤ `co_location_threshold` (default: 8).

**Trade-offs:**

| Pro | Con |
|---|---|
| Zero relay bandwidth | Single node = SPOF for the room |
| Minimum latency (no inter-node hop) | Fails when room exceeds node capacity |
| Maximum simplicity | Not geo-aware — distant participants pay extra RTT to the node |

---

### GEO_AWARE

Place the participant on the SFU node with the lowest estimated RTT to the participant's region.

**Score function:**
```
Score(node) = -1 × estimated_rtt_ms(peer.region, node.region)
```

**Used when:** `placement_strategy == GEO_AWARE`.

**Trade-offs:**

| Pro | Con |
|---|---|
| Minimizes publisher→SFU latency | Cross-region rooms always have relay hops |
| Resilient: multiple nodes host the room | Relay bandwidth grows with room size |
| Better for subscribe-heavy rooms (live streaming) | More complex topology to manage |

---

### POLICY (PlacementPolicy)

Full control delegated to the Policy Executor. The policy receives the full `ClusterSnapshot` and `RoomState` and returns any valid node.

**Common implementations:**

```
Latency-weighted gravity:
Score(node) =
    α × (1 - cpu_load_pct / 100)
  + β × (participants_on_node(room) / total_room_participants)      ← co-location pull
  + γ × (1 / (estimated_rtt_ms(peer.region, node.region) + 1))     ← geo pull

where α + β + γ = 1 (configurable weights via policy_hints)
```

---

## Multi-Node Room Topology

When a room spans multiple SFU nodes, the Room Manager tracks the full topology:

```
RoomTopology {
    node_groups:  { SFU-A: [P1, P2], SFU-B: [P3, P4], SFU-C: [P5] }
    relay_graph:  [ (SFU-A, SFU-B), (SFU-A, SFU-C), (SFU-B, SFU-C) ]
    version:      17
}
```

### Hub vs. Full Mesh

For rooms spanning K nodes, the relay graph can be:

| Topology | Relay connections | Bandwidth | Bottleneck |
|---|---|---|---|
| **Full mesh** | K × (K-1) / 2 edges | O(N²) streams | All nodes share load |
| **Hub model** | K edges (each leaf → hub) | O(N × K) but hub is 2× | Hub node bandwidth |
| **Tree** | K-1 edges, depth ≤ log K | O(N × log K) but bounded depth | Inner nodes |

The `CascadeRoutingPolicy` decides which model to use. The default is full mesh (direct path per node-pair). The hub model is recommended for rooms with > 20 nodes.

**Platform constraint:** Relay depth ≤ 2 hops (publisher → at most 1 relay node → subscriber). Hub model satisfies this: leaf → hub → leaf is exactly 2 hops.

### Topology Version

Every topology change increments `RoomTopology.version`. The Subscription Engine checks the version on each recompute trigger to detect concurrent modifications and apply the latest snapshot.

---

## Cascade Relay Graph Construction

After each placement write, the Room Manager rebuilds the room's relay graph:

```mermaid
flowchart TB
    TOPO["Updated RoomTopology\n(new participant placed)"] --> PAIRS["Compute all\n(publisher_node, subscriber_node) pairs\nwhere they differ"]
    PAIRS --> POLICY["Call CascadeRoutingPolicy\nfor each unique pair\n(Policy Executor)"]
    POLICY --> MERGE["Merge into relay graph\nedge list + SSRC sets"]
    MERGE --> DIFF["Diff vs previous relay graph"]
    DIFF --> OPEN["Open new relay streams\n(via Relay Manager on affected nodes)"]
    DIFF --> CLOSE["Close removed relay streams\n(after drain window)"]
    OPEN --> GOSSIP["Update relay/graph/{node_id}\nin gossip hot tier"]
```

The relay graph is rebuilt **lazily** — only after placement changes, not continuously. Between placements, the active relay graph is stable.

---

## Migration Mechanics

Migration is the most operationally sensitive operation. A migration interrupts media for 200–800 ms. The Room Manager follows a strict protocol to minimize disruption.

### Migration Phases

```mermaid
sequenceDiagram
    participant RM  as Room Manager
    participant SN1 as Source SFU Node
    participant SN2 as Target SFU Node
    participant SE  as Subscription Engine
    participant GW  as Signal Gateway
    participant C   as Client

    Note over RM: Phase 1: Prepare

    RM->>SN2: PreparePeer(peer_id, room_id)
    SN2->>SN2: Allocate ICE credentials, DTLS context
    SN2-->>RM: NewICECredentials { ufrag, pwd, candidates }

    RM->>SN1: BeginPreMigrationRelay(peer_id, target=SN2)
    SN1->>SN2: Establish relay streams for peer's subscriptions

    Note over RM: Phase 2: ICE Migration

    RM->>GW: SignalICERestart(peer_id, target_candidates=SN2.candidates)
    GW->>C: ICERestartSignal { ufrag, pwd, candidates }
    C->>SN2: ICE connectivity checks
    C->>SN2: DTLS handshake (new keys)
    SN2-->>RM: PeerReady(peer_id)

    Note over RM: Phase 3: Cutover

    RM->>SE: RecomputeSubscriptions(room, peer → SN2)
    SE->>SN2: SetSubscriptionTable(v_new)  [local subs now live on SN2]
    Note over SN1, SN2: Drain window: 500ms — SN1 relay keeps old in-flight packets

    Note over RM: Phase 4: Cleanup

    RM->>SN1: TeardownPeer(peer_id)
    SN1->>SN1: Close ICE/DTLS/SRTP session for peer
    RM->>SS: UpdatePlacement(peer → SN2) [Raft write]
```

### Migration Failure Handling

| Failure point | Recovery |
|---|---|
| SN2 PreparePeer fails (node went down) | Choose different target; retry Phase 1 |
| ICE restart times out (client unreachable) | Abort migration; keep peer on SN1; log |
| Client disconnects during migration | Treat as LeaveRoom; clean up both nodes |
| SN1 crashes before Phase 4 cleanup | SN2 has the peer; SN1 is being cleaned up by NHM |

### Migration Rate Limiting

The platform enforces a maximum migration concurrency to prevent thundering herd:

| Limit | Default | Config |
|---|---|---|
| Max concurrent migrations per node | 10% of active peers | `rebalancing.max_concurrent_migrations_pct` |
| Minimum interval between migration waves | 5 s | `rebalancing.wave_interval_secs` |
| Max migrations per wave | 20% of node's peers | `rebalancing.max_migration_pct` |

---

## Node Failure Recovery

Node failure recovery is not a migration — it is a forced client reconnection. A dead node's DTLS/SRTP state cannot be exported.

```mermaid
sequenceDiagram
    participant NHM as Node Health Monitor
    participant SS  as State Store (Raft)
    participant RM  as Room Manager
    participant PE  as Policy Executor
    participant GW  as Signal Gateway
    participant C   as Clients on Dead Node

    NHM->>SS: DeclareNodeFailed(SFU-1) [Raft write]
    SS->>RM: Apply: NodeFailed(SFU-1)

    RM->>SS: GetRoomsOnNode(SFU-1)
    SS-->>RM: [Room-A, Room-B, ...]

    loop For each affected room
        RM->>SS: GetRoomTopology(room)
        RM->>PE: EvaluatePlacement(room, orphaned_peers, cluster_without_SFU-1)
        PE-->>RM: PlacementDecisions[...]

        RM->>SS: BatchWritePlacements(peers → new nodes) [Raft write]
        RM->>GW: BulkSignalICERestart(peer_ids, new_nodes)
        GW->>C: ICERestartSignal per peer (do not wait for reply)
    end

    Note over C: Clients reconnect independently\n(ICE restart + DTLS handshake on new node)
    Note over NHM: Target: all ICERestart signals sent within 3s of failure declaration
```

### Why Not State Migration?

| Attempt | Why It Fails |
|---|---|
| Copy SRTP keys from dead node | Dead node cannot serve a key export RPC |
| Pre-replicate SRTP keys to other nodes | DTLS keying is per-session; keys cannot be pre-distributed without changing the security model |
| Use a standby shadow session | Doubles SRTP compute on every node; not practical at scale |

Client ICE restart achieves equivalent reliability: the client re-establishes a fresh DTLS session on the new node within 1–2 s, which is within the natural congestion recovery window of audio/video codecs (Opus PLC, VP8 packet loss concealment).

### Partial Failure Modes

| Scenario | Detection | Response |
|---|---|---|
| Node isolated by network partition (alive but unreachable) | SWIM gossip: indirect probes fail → Dead | Same as hard failure; treat as Dead to avoid split-brain |
| Node overloaded but alive | CPU/bandwidth metric threshold | Rebalancing (migration), not failure recovery |
| Node rebooting (graceful drain) | Admin API: `DrainNode` | Planned migration of all peers (migration protocol, not reconnect) |

---

## Trade-off Analysis

### Co-location vs. Geo-aware Placement

| Dimension | Co-location | Geo-aware |
|---|---|---|
| Intra-room media latency | Minimal (no relay hop) | Adds relay latency (1–80 ms depending on distance) |
| Reliability | SPOF per room | Room survives individual node failure |
| Relay bandwidth cost | 0 | bitrate × (nodes − 1) |
| Operational complexity | Low | Medium |
| Best use case | Small video calls, same-region peers | Live streaming, global audience |

### Eager vs. Lazy Rebalancing

| Dimension | Eager (immediate migration on threshold) | Lazy (wait for sustained load) |
|---|---|---|
| Responsiveness to spikes | Responds immediately | May miss short spikes |
| Migration disruption | Higher (more frequent migrations) | Lower |
| CPU threshold jitter | Can oscillate (migrate, load drops, migrate back) | Requires sustained load (30 s window) |
| Recommendation | Use lazy with hysteresis: trigger at 85%, relax at 70% | — |

### Room Size Impact on Relay Graph

| Room size | Node strategy | Relay edges | Relay bandwidth |
|---|---|---|---|
| ≤ 8 peers | Co-location (1 node) | 0 | 0 |
| 9–50 peers | 2–5 nodes, full mesh | ≤ 10 edges | Moderate |
| 51–200 peers | 5–20 nodes, hub model | ≤ 20 edges | Hub is bottleneck |
| > 200 peers | 20+ nodes, tree topology | ≤ 40 edges | Bounded per-node relay |
