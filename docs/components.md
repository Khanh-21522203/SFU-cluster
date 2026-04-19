# SFU Cluster Platform — Component Specifications

> **Related:** [architecture.md](./architecture.md)
> **Version:** 0.1 (Draft)

Detailed specifications for every component from the C3 diagrams. Read this when implementing or debugging a specific subsystem.

---

## Table of Contents

1. [Signal Gateway](#signal-gateway)
2. [Room Manager](#room-manager)
3. [Subscription Engine](#subscription-engine)
4. [Policy Executor](#policy-executor)
5. [Node Health Monitor](#node-health-monitor)
6. [Cluster Admin API](#cluster-admin-api)
7. [SFU Node — RTP Router](#sfu-node--rtp-router)
8. [SFU Node — RTCP Engine](#sfu-node--rtcp-engine)
9. [SFU Node — Relay Manager](#sfu-node--relay-manager)
10. [Background Workers](#background-workers)

---

## Signal Gateway

### Purpose

The Signal Gateway is the **sole entry point** for all client signaling. It is stateless with respect to media — it never touches an RTP packet. Its only job is to authenticate sessions, parse WebRTC signaling messages, and route events to the Room Manager.

### Signaling Session Lifecycle

```mermaid
stateDiagram-v2
    [*] --> Connected : WebSocket / gRPC stream established
    Connected --> Authenticated : JWT validated
    Authenticated --> InRoom : JoinRoom accepted by Room Manager
    InRoom --> Authenticated : LeaveRoom
    InRoom --> [*] : Connection dropped (timeout / client exit)
    Authenticated --> [*] : Connection dropped
```

### Event Types Handled

| Event (Client → Gateway) | Forwarded To | Description |
|---|---|---|
| `JoinRoom { room_id, peer_id, offer_sdp }` | Room Manager | Initial room join request with WebRTC offer |
| `IceCandidate { peer_id, candidate }` | SFU Node (direct) | Trickle ICE candidate relay |
| `LeaveRoom { peer_id }` | Room Manager | Graceful participant exit |
| `UpdateSubscription { peer_id, config }` | Subscription Engine | Client-driven subscription change (e.g. unsubscribe from a track) |

| Event (Gateway → Client) | Trigger | Description |
|---|---|---|
| `JoinResponse { answer_sdp, ice_candidates }` | Room Manager response | WebRTC answer + SFU candidates |
| `IceRestart { new_ice_credentials }` | Room Manager (migration/failure) | Signal client to restart ICE on new node |
| `PeerJoined { peer_id, track_ids }` | Room Manager event | Notify participant of new publisher |
| `PeerLeft { peer_id }` | Room Manager event | Notify participant of departed publisher |

### Rate Limiting

Per-room and per-IP limits enforced at the Gateway to prevent signaling storms:

| Limit | Default | Config key |
|---|---|---|
| Join events per room per second | 10 | `gateway.rate_limit.join_per_room_per_sec` |
| ICE candidates per peer per second | 20 | `gateway.rate_limit.ice_candidates_per_sec` |
| Max concurrent connections per IP | 100 | `gateway.rate_limit.max_connections_per_ip` |

---

## Room Manager

### Purpose

The Room Manager owns the **room lifecycle** and **participant placement**. It is the highest-stakes service in the control plane. All decisions about which SFU node a participant is placed on flow through here.

### Room State Machine

```mermaid
stateDiagram-v2
    [*] --> Empty : CreateRoom()
    Empty --> Active : First participant joins
    Active --> Active : Participants join/leave (count > 0)
    Active --> Empty : Last participant leaves
    Empty --> [*] : DestroyRoom() or idle GC
```

### Placement Decision Flow

```mermaid
flowchart TB
    Join["ParticipantJoin(\nroom_id, peer_info)"] --> GetTopo["Fetch RoomTopology\nfrom State Store\n(gossip hot tier)"]
    GetTopo --> GetCap["Fetch ClusterSnapshot\n(node capacities)"]
    GetCap --> CallPolicy["Policy Executor:\nEvaluatePlacement(\nroom, peer, candidates, context)"]
    CallPolicy --> WriteRaft["Write Placement\nto Raft strong tier\n(linearizable)"]
    WriteRaft --> SignalNode["Signal SFU Node:\nInitICE(peer_id, offer_sdp)"]
    SignalNode --> TriggerSubs["Trigger Subscription Engine:\nRecomputeSubscriptions(room)"]
    TriggerSubs --> Return["Return answer_sdp\nto Signal Gateway"]
```

### Multi-Node Room Topology

The Room Manager maintains a `RoomTopology` record for each active room:

```
RoomTopology {
    room_id:      RoomId,
    participants: HashMap<PeerId, ParticipantState>,
    node_groups:  HashMap<NodeId, Vec<PeerId>>,   // which peers are on which node
    relay_graph:  Vec<(NodeId, NodeId)>,           // active relay edges
    version:      u64,                             // incremented on every change
}

ParticipantState {
    peer_id:         PeerId,
    node:            NodeId,
    publisher_tracks: Vec<TrackInfo>,
    subscriptions:   Vec<TrackId>,    // tracks they receive
    joined_at:       Instant,
    state:           PeerState,       // Connecting | Active | Migrating | Leaving
}
```

### Migration Coordinator

When a participant must be moved (rebalancing or node failure):

```mermaid
sequenceDiagram
    participant RM  as Room Manager
    participant SN1 as Source SFU Node
    participant SN2 as Target SFU Node
    participant GW  as Signal Gateway
    participant C   as Client

    RM->>SN2: PreparePeer(peer_id)
    SN2-->>RM: new_ice_credentials

    RM->>SN1: EstablishRelayToTarget(peer_id, target=SN2)
    SN1->>SN2: Begin pre-migration relay stream

    RM->>GW: SignalICERestart(peer_id, new_node=SN2)
    GW->>C: ICERestartSignal(new_ice_credentials)

    C->>SN2: ICE connectivity checks + DTLS handshake
    Note over SN1, SN2: Drain window: ~500ms (both nodes active)

    RM->>SN1: TeardownPeer(peer_id)
    RM->>SS: UpdatePlacement(peer_id → SN2) [Raft write]
```

---

## Subscription Engine

### Purpose

Decides **which media tracks each participant receives** and pushes the resulting `SubscriptionTable` snapshot to the relevant SFU nodes. This is independent from placement — a participant can change their subscription without rejoining.

### Subscription Plan Computation

```mermaid
flowchart TB
    Trigger["Trigger:\nParticipantJoined · ParticipantLeft\nTrackAdded · TrackRemoved\nManual unsubscribe"] --> FetchRoom["Fetch RoomTopology\n(gossip hot tier)"]
    FetchRoom --> CallPolicy["Policy Executor:\nComputeSubscriptions(\nsubscriber, publishers, room_config)"]
    CallPolicy --> BuildPlan["Build SubscriptionPlan:\nMap[TrackId → SubConfig]"]
    BuildPlan --> Diff["Diff vs current plan (v_n-1)\n→ added / removed / changed entries"]
    Diff --> PushLocal["Push local SubscriptionTable\nto SFU Node where subscriber lives"]
    Diff --> PushRelay["Establish / teardown\ninter-node relay streams\nfor non-local publishers"]
```

### SubscriptionTable Schema

This is the data structure written by the Subscription Engine and read lock-free by the forwarding engine:

```
SubscriptionTable {
    version:  u64,
    entries:  HashMap<SSRC, Vec<EgressEntry>>,
}

EgressEntry {
    subscriber_id:    PeerId,
    transport:        TransportKey,        // index into SRTP session pool
    simulcast_config: LayerConfig,         // { spatial: 0|1|2, temporal: 0|1|2 }
    max_bitrate_kbps: u32,
    active:           bool,                // soft-pause without teardown
}
```

### Relay Stream Lifecycle

The Subscription Engine owns relay stream creation and teardown:

| Event | Action |
|---|---|
| Subscriber on Node B subscribes to publisher on Node A | Establish QUIC relay stream A→B for publisher's SSRC |
| Last subscriber on Node B unsubscribes from publisher on Node A | Tear down relay stream A→B |
| Publisher leaves | Tear down all relay streams for publisher's SSRCs |
| Subscriber migrates from Node B to Node C | Establish A→C, tear down A→B (after drain) |

---

## Policy Executor

### Purpose

The **only** surface where product engineers write custom logic. It is a separate process exposing a gRPC interface. It receives immutable context snapshots and returns decisions. It has no side effects.

### Isolation Model

```mermaid
flowchart LR
    subgraph CtrlPlane["Control Plane Process"]
        RM["Room Manager"]
        SE["Subscription Engine"]
        NHM["Node Health Monitor"]
    end

    subgraph ExecProc["Policy Executor Process\n(separate binary)"]
        GRPCServer["gRPC Server"]
        PP["PlacementPolicy\n(impl)"]
        SP["SubscriptionPolicy\n(impl)"]
        RP["RebalancingPolicy\n(impl)"]
        CP["CascadeRoutingPolicy\n(impl)"]
        LP["LayerHintPolicy\n(impl)"]
        EP["EvictionPolicy\n(impl)"]
        GRPCServer --> PP & SP & RP & CP & LP & EP
    end

    RM -- "gRPC call (50ms deadline)" --> GRPCServer
    SE -- "gRPC call (50ms deadline)" --> GRPCServer
    NHM -- "gRPC call (50ms deadline)" --> GRPCServer
```

### Timeout and Fallback

| Scenario | Behavior |
|---|---|
| Policy call returns within 50 ms | Use returned decision |
| Policy call exceeds 50 ms | Cancel call; use `last_good` result (if available) or `builtin_default` |
| Policy Executor process is unreachable | Use `builtin_default` for all decisions; log alert |
| Policy function panics (caught by executor) | Return gRPC error; control plane uses fallback |
| Policy reconnects after outage | Resume normal calls; last-good cache is cleared |

### Policy Observability

Every policy call is wrapped with:
- **OpenTelemetry span**: `policy.placement`, `policy.subscription`, etc.
- **Latency histogram**: per policy type
- **Error counter**: timeout, panic, fallback rate
- **Decision audit log**: sampled policy inputs + outputs for replay debugging

---

## Node Health Monitor

### Purpose

Tracks liveness of all SFU nodes and declares failures. Uses SWIM gossip for fast failure detection (AP), then writes to Raft for authoritative failure records (CP).

### Failure Detection Protocol

```mermaid
sequenceDiagram
    participant NHM as Node Health Monitor
    participant NA  as Node A (probe target)
    participant NB  as Node B (indirect probe helper)
    participant SS  as State Store (Raft)
    participant RM  as Room Manager

    loop Every 1s
        NHM->>NA: ping (direct probe)
        alt NA responds within 200ms
            NA-->>NHM: ack  — stay Alive
        else No response
            NHM->>NB: ping-req(NA)  [indirect probe, 3 random peers]
            NB->>NA: ping
            alt NA responds via NB
                NA-->>NB: ack
                NB-->>NHM: forwarded ack — stay Alive
            else Still silent
                NHM->>NHM: mark NA = Suspect
                Note over NHM: gossip("NA=Suspect") to peers
                Note over NHM: wait 2s for late ack
            end
        end
    end

    Note over NHM: Suspect for 2s with no ack
    NHM->>SS: MarkNodeDead(NA) [Raft write — linearizable]
    SS-->>NHM: OK
    NHM->>RM: NodeFailed(NA)
    RM->>RM: Begin room migration for NA's participants
```

| Property | Value |
|---|---|
| Probe interval | 1 s |
| Probe timeout | 200 ms |
| Indirect probers | 3 random live peers |
| Suspect timeout | 2 s |
| Total failure detection time | ~3–5 s worst case |

---

## Cluster Admin API

### Purpose

Operator-facing API for cluster management. Exposes over HTTP REST and gRPC.

### Endpoints

| Endpoint | Method | Description |
|---|---|---|
| `/cluster/state` | GET | Full cluster snapshot: nodes, rooms, relay topology |
| `/cluster/nodes/{id}/drain` | POST | Gracefully drain all participants from a node |
| `/cluster/nodes/{id}/capacity` | PUT | Override node capacity hints (e.g. reserved headroom) |
| `/cluster/rebalance` | POST | Manually trigger rebalancing evaluation |
| `/rooms/{id}` | GET | Room topology: participants, track list, relay graph |
| `/rooms/{id}/participants/{pid}` | DELETE | Force-evict a participant |
| `/metrics` | GET | Prometheus metrics (per-node, per-room, per-stream) |
| `/policy/reload` | POST | Signal Policy Executor to hot-reload implementations |

---

## SFU Node — RTP Router

### Purpose

The forwarding hot path. Reads the Subscription Table atomically, routes each incoming RTP packet to the correct set of subscribers, applies simulcast layer gating, and re-encrypts with per-subscriber SRTP keys.

### Packet Processing Pipeline

```mermaid
flowchart TB
    UDP["Incoming UDP packet"] --> ICE_DEMUX["ICE / DTLS / RTP demux\n(by packet type)"]
    ICE_DEMUX -- RTP --> DECRYPT["SRTP Decrypt\n(per-session key from DTLS)"]
    DECRYPT --> SSRC_DEMUX["SSRC Demux\n→ publisher identity"]
    SSRC_DEMUX --> NACK_BUF["NACK Buffer\nStore last ~200ms for retransmission"]
    NACK_BUF --> ST_LOAD["Subscription Table\natomic_load(snapshot_ptr)"]
    ST_LOAD --> EGRESS_LOOP["For each EgressEntry:"]
    EGRESS_LOOP --> LAYER_GATE["Simulcast Layer Gate\nDrop if packet doesn't match LayerConfig"]
    LAYER_GATE --> SSRC_REMAP["SSRC Rewriter\nRewrite SSRC+seq on egress for subscriber stability"]
    SSRC_REMAP --> ENCRYPT["SRTP Re-encrypt\n(subscriber's SRTP context)"]
    ENCRYPT --> UDP_OUT["UDP send to subscriber"]
```

### Resource Limits

| Limit | Default | Config key |
|---|---|---|
| Max active SRTP sessions per node | 2000 | `forwarding.max_srtp_sessions` |
| NACK buffer depth | 200 ms of sent packets | `forwarding.nack_buffer_ms` |
| Max SSRC remapping table entries | 10,000 | `forwarding.max_ssrc_remapping_entries` |
| Max simulcast layers per track | 3 (spatial) × 3 (temporal) | Fixed |

### What Is Fixed (Non-Customizable)

| Function | Why Fixed |
|---|---|
| SRTP encrypt/decrypt | Security-critical; algorithm negotiated in SDP |
| SSRC rewriting logic | Correctness-critical for subscriber-side jitter buffers |
| NACK retransmission | Quality-critical on the hot path |
| Simulcast layer gating | Must be deterministic for CC feedback accuracy |
| TWCC feedback aggregation | Protocol-level correctness |

---

## SFU Node — RTCP Engine

### Purpose

Handles all RTCP control messages: sending TWCC feedback to publishers, generating PLI/FIR for keyframe requests, processing NACKs, and aggregating quality statistics.

### RTCP Message Types

| Direction | Message | Trigger | Action |
|---|---|---|---|
| SFU → Publisher | **TWCC** (Transport-Wide CC) | Every 100 ms | Aggregate packet arrival times; send feedback for sender-side BWE |
| SFU → Publisher | **PLI** (Picture Loss Indication) | Layer switch or subscriber join | Tell publisher to send a new keyframe |
| SFU → Publisher | **FIR** (Full Intra Request) | Subscriber-requested keyframe | Force full keyframe from publisher |
| Publisher → SFU | **NACK** | Publisher notified of SFU gap? *(rarely used)* | No-op; SFU sends NACKs, not receives them on pub path |
| Subscriber → SFU | **REMB** / **TWCC** | Per subscriber congestion signal | Feed to LayerHintPolicy recommendation |
| SFU → Subscriber | **NACK** (retransmit) | Subscriber sends NACK for a missed packet | Re-send from NACK buffer |

---

## SFU Node — Relay Manager

### Purpose

Manages the lifecycle of inter-SFU QUIC relay connections. Establishes connections to other SFU nodes on demand, multiplexes per-track streams inside each connection, and handles reconnection on relay link failure.

### Connection Model

```mermaid
flowchart LR
    subgraph NodeA["SFU Node A"]
        RM_A["Relay Manager A"]
        S1["QUIC stream: SSRC-101"]
        S2["QUIC stream: SSRC-102"]
        S3["QUIC stream: SSRC-201"]
        RM_A --> S1 & S2 & S3
    end

    subgraph NodeB["SFU Node B"]
        RM_B["Relay Manager B"]
    end

    subgraph NodeC["SFU Node C"]
        RM_C["Relay Manager C"]
    end

    S1 & S2 -- "QUIC connection A→B" --> RM_B
    S3 -- "QUIC connection A→C" --> RM_C
```

One QUIC connection per node-pair. Inside each connection, one bidirectional stream per forwarded SSRC. Streams are opened on demand by the Subscription Engine and closed when the last subscriber unsubscribes.

### Relay Stream Failure Handling

```mermaid
stateDiagram-v2
    [*] --> Opening : Subscription Engine requests relay
    Opening --> Active : QUIC stream established
    Active --> Degraded : Packet loss > 5% sustained 5s
    Degraded --> Active : Loss recovers
    Degraded --> Failed : Connection times out
    Failed --> Opening : Subscription Engine re-requests (new connection)
    Active --> Closed : Last subscriber unsubscribes
    Closed --> [*]
```

On `Failed → Opening`, the Subscription Engine is notified. It calls `CascadeRoutingPolicy.select_relay_path()` to potentially choose an alternate route.

---

## Background Workers

All workers run as background Tokio tasks on each node and on the Control Plane.

```mermaid
flowchart TB
    BG["Background Worker Supervisor"]

    BG --> HB["💓 Heartbeat Sender\nTrigger: every 1s\nAction: send heartbeat to Node Health Monitor"]
    BG --> MS["📊 Metrics Collector\nTrigger: every 15s\nAction: aggregate per-node counters · publish to Prometheus /metrics"]
    BG --> RB["⚖️ Rebalancing Evaluator\nTrigger: NHM signal or CPU threshold\nAction: call RebalancingPolicy · build migration plan · hand to Room Manager"]
    BG --> GC["🗑 Session GC\nTrigger: every 30s\nAction: remove stale DTLS/SRTP sessions for departed peers"]
    BG --> RL["🔗 Relay Health Checker\nTrigger: every 5s\nAction: ping each active relay connection · evict dead streams"]
    BG --> ST_GC["📋 Subscription Table GC\nTrigger: every 60s\nAction: remove unreferenced old snapshots (refcount = 0)"]
```

### Metrics Collector — Key Metrics Published

| Metric | Type | Labels |
|---|---|---|
| `sfu_active_peers` | Gauge | `node_id`, `room_id` |
| `sfu_rtp_packets_forwarded_total` | Counter | `node_id`, `direction` |
| `sfu_srtp_decrypt_errors_total` | Counter | `node_id` |
| `sfu_nack_retransmissions_total` | Counter | `node_id` |
| `sfu_relay_streams_active` | Gauge | `node_id`, `peer_node` |
| `sfu_relay_packet_loss_ratio` | Gauge | `node_id`, `peer_node` |
| `sfu_subscription_table_version` | Gauge | `node_id` |
| `sfu_policy_call_duration_ms` | Histogram | `policy_type` |
| `sfu_policy_fallback_total` | Counter | `policy_type`, `reason` |
| `sfu_node_cpu_pct` | Gauge | `node_id` |
| `sfu_node_egress_bandwidth_gbps` | Gauge | `node_id` |
