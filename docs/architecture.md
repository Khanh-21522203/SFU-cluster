# SFU Cluster Platform — Architecture (C4 Model)

> **Version:** 0.1 (Draft) · **Last Updated:** 2026-04-19 · **Status:** In Review

This document describes the architecture of the **SFU Cluster Platform**, a distributed backend for real-time audio/video communication built in Rust. It follows the [C4 model](https://c4model.com/) (Context → Containers → Components) and covers all design decisions, invariants, data flows, concurrency strategy, and configuration.

---

## Table of Contents

1. [Goals & Non-Goals](#goals--non-goals)
2. [C1 — System Context](#c1--system-context)
3. [C2 — Container Diagram](#c2--container-diagram)
4. [C3 — Component Diagrams](#c3--component-diagrams)
5. [Data Flows](#data-flows)
6. [Core Invariants](#core-invariants)
7. [Concurrency & Threading Model](#concurrency--threading-model)
8. [Bandwidth & Congestion Control Architecture](#bandwidth--congestion-control-architecture)
9. [Cluster Management](#cluster-management)
10. [Configuration Reference](#configuration-reference)
11. [Design Decision Log](#design-decision-log)
12. [Implementation Checklist](#implementation-checklist)
13. [Open Questions](#open-questions)
14. [Future Work](#future-work)

---

## Goals & Non-Goals

### Goals (v1)

| # | Goal |
|---|---|
| G1 | Distributed SFU cluster with strict data-plane / control-plane separation |
| G2 | Hot-path media forwarding is fixed, highly optimized, and never blocked by policy logic |
| G3 | Policy framework: engineers customize routing, placement, and subscription algorithms only |
| G4 | Support multi-node rooms with inter-SFU relay at bounded cascade depth |
| G5 | Fault tolerance — cluster survives minority node failures with < 3 s recovery for reconnecting clients |
| G6 | Operational simplicity — single binary, TOML config, gRPC APIs |

### Non-Goals (v1)

| # | Non-Goal | Reason |
|---|---|---|
| NG1 | Transcoding or media mixing (MCU functions) | SFU design; compute cost is prohibitive |
| NG2 | Frontend / SDK / WebRTC browser code | Backend only |
| NG3 | SIP / H.323 / non-WebRTC signaling | Out of scope; ICE/DTLS/SRTP only |
| NG4 | Per-room recording or media storage | A separate pipeline concern |
| NG5 | Kubernetes operator / cloud-native autoscaling | Out of scope for v1 |
| NG6 | Multi-tenant billing or quota enforcement | Infrastructure platform only |

---

## C1 — System Context

```mermaid
C4Context
    title System Context — SFU Cluster Platform

    Person(peer, "WebRTC Endpoint", "Browser, mobile, or native app sending and receiving RTP media")
    Person(operator, "Platform Operator", "DevOps / SRE managing cluster health, draining nodes, deploying policies")
    Person(developer, "Product Engineer", "Writes policy implementations (placement, subscription, routing algorithms)")

    System(sfu, "SFU Cluster Platform", "Distributed SFU backend: media forwarding, room management, policy-driven routing")

    System_Ext(signal, "Signaling Client", "Application server sending join/leave/offer/answer on behalf of peers")

    Rel(peer, sfu, "ICE / DTLS / SRTP — media + RTCP", "UDP")
    Rel(signal, sfu, "Room join · offer/answer · ICE candidates", "WebSocket / gRPC")
    Rel(operator, sfu, "Drain nodes · trigger rebalance · cluster health", "HTTP REST / gRPC")
    Rel(developer, sfu, "Deploy Policy Executor implementing policy traits", "Binary / plugin")

    UpdateLayoutConfig($c4ShapeInRow="2", $c4BoundaryInRow="1")
```

### External Interfaces

| Interface | Protocol | Direction | Description |
|---|---|---|---|
| Media (ICE/DTLS/SRTP) | UDP | Inbound + Outbound | RTP streams between clients and SFU nodes |
| Signaling | WebSocket / gRPC stream | Inbound | SDP offer/answer, ICE candidates, join/leave events |
| Admin API | HTTP REST / gRPC | Inbound | Cluster management: node drain, rebalancing, stats |
| Metrics | Prometheus text | Outbound | Internal observability — per-node, per-room, per-stream |
| Policy Plugin | gRPC (in-process or over loopback) | Inbound to executor | Placement, subscription, relay path decisions |

---

## C2 — Container Diagram

All roles are compiled from one binary (`sfu-cluster --role=…`).

```mermaid
C4Container
    title Container Diagram — SFU Cluster Platform

    Person(peer, "WebRTC Endpoint", "Sends/receives RTP media")
    Person(signal_client, "Signaling Client", "App server — sends signaling on behalf of peers")
    Person(operator, "Operator", "Cluster management")

    System_Boundary(cluster, "SFU Cluster") {
        Container(gw, "Signal Gateway", "Rust · Tokio · WebSocket / gRPC", "Authenticates signaling sessions. Parses offer/answer, ICE candidates. Maintains long-lived signaling connections. Forwards events to Room Manager.")
        Container(sfu, "SFU Node", "Rust · Tokio · quinn (QUIC) · webrtc-rs", "Terminates ICE/DTLS/SRTP from peers. Forwards RTP on the hot path via Subscription Table. Participates in inter-node QUIC relay mesh.")
        Container(ctrl, "Control Plane", "Rust · Tokio · openraft · SWIM gossip", "Room Manager · Subscription Engine · Policy Executor · Node Health Monitor. Computes placement and subscription decisions. Pushes Subscription Table snapshots to SFU nodes.")
        Container(store, "Cluster State Store", "Raft (strong tier) + SWIM Gossip (hot tier)", "Two-tier state. Raft for placement writes (linearizable). Gossip for fast topology reads. Single source of truth for room ownership and node capacity.")
        Container(policy, "Policy Executor", "Rust or any language via gRPC", "Isolated process implementing policy traits: PlacementPolicy, SubscriptionPolicy, LayerHintPolicy, RebalancingPolicy, CascadeRoutingPolicy, EvictionPolicy.")
    }

    Rel(peer, sfu, "ICE / DTLS / SRTP", "UDP")
    Rel(signal_client, gw, "SDP, ICE candidates, join/leave", "WebSocket / gRPC")
    Rel(gw, ctrl, "Room join/leave events", "in-process / gRPC")
    Rel(ctrl, store, "Read/write room topology, node state", "Raft + gRPC")
    Rel(ctrl, sfu, "Push Subscription Table snapshots", "gRPC")
    Rel(ctrl, policy, "Request placement/subscription decisions", "gRPC")
    Rel(sfu, sfu, "Inter-node media relay", "QUIC")
    Rel(operator, ctrl, "Admin operations", "HTTP REST / gRPC")

    UpdateLayoutConfig($c4ShapeInRow="3", $c4BoundaryInRow="1")
```

### Container Summary

| Container | Role | Instances | Notes |
|---|---|---|---|
| **Signal Gateway** | Signaling entry point, auth, session management | 2+ behind L4 LB | Stateless; no media path |
| **SFU Node** | Media forwarding, ICE/DTLS/SRTP termination, relay | Scales horizontally | One binary per machine |
| **Control Plane** | Room placement, subscription routing, health | 2–3 (active/standby or sharded by room range) | Stateless logic; state in Store |
| **Cluster State Store** | Distributed state: room topology, node capacity, failure records | 3–5 nodes (Raft quorum) | Raft for writes, gossip daemon on same hosts |
| **Policy Executor** | Customizable policy algorithms | 1+ per Control Plane instance | Isolated; hot-reloadable |

---

## C3 — Component Diagrams

### Control Plane

```mermaid
flowchart TB
    GW["🌐 Signal Gateway\ngRPC · WebSocket\n──────────────\n• AuthN (JWT / HMAC)\n• Rate limiting\n• Event forwarding to Room Manager"]

    RM["🏠 Room Manager\n──────────────\n• Room lifecycle (create/destroy)\n• Participant placement\n• Multi-node topology management\n• Migration coordination"]

    SE["📡 Subscription Engine\n──────────────\n• Compute subscription plans\n• Push SubscriptionTable to SFU nodes\n• Relay stream establishment\n• Subscription versioning"]

    PE["🔌 Policy Executor\n──────────────\n• PlacementPolicy\n• SubscriptionPolicy\n• LayerHintPolicy\n• RebalancingPolicy\n• CascadeRoutingPolicy\n• EvictionPolicy"]

    NHM["🩺 Node Health Monitor\n──────────────\n• Heartbeat tracking\n• SWIM gossip integration\n• Failure declaration\n• Rebalancing trigger"]

    SS["🗄 Cluster State Store\n──────────────\n• Raft strong tier (placement writes)\n• Gossip hot tier (topology reads)\n• Room ownership · Node capacity\n• Failure records"]

    GW --> RM
    RM --> PE
    RM --> SS
    SE --> PE
    SE --> SS
    NHM --> SS
    NHM --> RM
```

---

### SFU Node (Data Plane)

```mermaid
flowchart TB
    ICE["🧊 ICE Agent\n──────────────\n• STUN / TURN\n• Candidate gathering\n• Connectivity checks"]

    DTLS["🔐 DTLS State Machine\n──────────────\n• Handshake per peer session\n• Key material derivation\n• Passes keys to SRTP context"]

    SRTP_IN["🔓 SRTP Decrypt\n(per publisher session)"]

    ROUTER["⚡ RTP Router\nhot path\n──────────────\n• Reads Subscription Table (lock-free)\n• SSRC remapping\n• Simulcast layer gating\n• NACK buffer management"]

    ST["📋 Subscription Table\nRCU atomic pointer\n──────────────\n• Written by Control Plane\n• Read-only on forwarding path\n• Swapped atomically per snapshot"]

    SRTP_OUT["🔒 SRTP Re-encrypt\n(per subscriber session)"]

    RELAY_IN["📥 Relay Ingress\nQUIC streams from\nnon-local publishers"]

    RELAY_OUT["📤 Relay Egress\nQUIC streams to\nnon-local subscribers"]

    RTCP["📊 RTCP Engine\n──────────────\n• TWCC sender feedback\n• PLI / FIR generation\n• NACK retransmission\n• Jitter / loss stats"]

    ICE --> DTLS --> SRTP_IN --> ROUTER
    ROUTER --> SRTP_OUT
    ROUTER --> RELAY_OUT
    RELAY_IN --> ROUTER
    ST -. "lock-free read" .-> ROUTER
    ROUTER --> RTCP
```

---

## Data Flows

### Participant Join Flow

```mermaid
sequenceDiagram
    participant C  as WebRTC Endpoint
    participant GW as Signal Gateway
    participant RM as Room Manager
    participant PE as Policy Executor
    participant SS as State Store
    participant SN as SFU Node
    participant SE as Subscription Engine

    C->>GW: Join(room_id, peer_id, offer_sdp)
    GW->>GW: Authenticate session (JWT)
    GW->>RM: ParticipantJoin(room_id, peer_info)

    RM->>SS: GetRoomTopology(room_id)
    SS-->>RM: RoomTopology (current participants, node assignments)

    RM->>PE: EvaluatePlacement(room, peer, candidates)
    PE-->>RM: PlacementDecision { node: SFU-2, reason: "lowest_load" }

    RM->>SS: WritePlacement(room_id, peer_id, node=SFU-2)  [Raft]
    SS-->>RM: OK

    RM->>SN: InitICE(peer_id, offer_sdp)
    SN-->>RM: answer_sdp, ice_candidates

    RM->>SE: RecomputeSubscriptions(room_id, new_peer)
    SE->>PE: ComputeSubscriptions(subscriber, publishers, room_config)
    PE-->>SE: SubscriptionPlan [tracks to receive]
    SE->>SN: SetSubscriptionTable(snapshot_v2)
    SN-->>SE: OK

    RM-->>GW: answer_sdp, ice_candidates
    GW-->>C: JoinResponse(answer_sdp, ice_candidates)

    Note over C, SN: ICE connectivity checks + DTLS handshake
    Note over C, SN: Media flows (RTP/RTCP)
```

---

### RTP Forwarding Hot Path

```mermaid
sequenceDiagram
    participant P  as Publisher UDP socket
    participant DE as SRTP Decrypt
    participant RT as RTP Router
    participant ST as Subscription Table (RCU)
    participant SE as SRTP Re-encrypt
    participant S  as Subscriber UDP socket

    P->>DE: Encrypted RTP packet
    DE->>DE: Decrypt (AES-GCM / AES-CM via DTLS keys)
    DE->>RT: Plain RTP { ssrc, seq, ts, payload }
    RT->>ST: atomic_load(current_snapshot_ptr)
    ST-->>RT: Vec<EgressEntry> for this SSRC
    loop For each active EgressEntry
        RT->>RT: Check simulcast layer match
        RT->>SE: Forward RTP + EgressEntry
        SE->>SE: Re-encrypt with subscriber SRTP context
        SE->>S: Send encrypted RTP over UDP
    end
```

**Critical property:** Steps `ST → RT` involve a single atomic pointer load. No locks, no allocation, no syscall. The control plane swaps a new snapshot pointer via RCU — the forwarding path is never stalled.

---

### Node Failure Recovery Flow

```mermaid
sequenceDiagram
    participant NHM as Node Health Monitor
    participant SS  as State Store (Raft)
    participant RM  as Room Manager
    participant GW  as Signal Gateway
    participant C   as Affected Clients
    participant SN2 as SFU Node 2 (healthy)
    participant PE  as Policy Executor

    NHM->>NHM: 3 missed heartbeats from SFU-1
    NHM->>SS: MarkNodeFailed(node=SFU-1) [Raft write]
    SS-->>NHM: OK

    NHM->>RM: NodeFailed(node=SFU-1)
    RM->>SS: GetRoomsOnNode(SFU-1)
    SS-->>RM: [Room-A, Room-B, Room-C]

    loop For each affected room
        RM->>PE: EvaluatePlacement(room, orphaned_peers, candidates)
        PE-->>RM: PlacementDecision { node: SFU-2 }
        RM->>SS: UpdatePlacement(room, peers → SFU-2) [Raft]
        RM->>GW: NotifyICERestart(peer_ids=[...], new_node=SFU-2)
        GW->>C: ICERestartSignal(new_ice_candidates)
        C->>SN2: ICE restart → DTLS handshake → media resumes
    end

    Note over C, SN2: Target: client reconnected < 2 s after failure declaration
```

---

### Rebalancing Flow

```mermaid
sequenceDiagram
    participant NHM as Node Health Monitor
    participant RM  as Room Manager
    participant PE  as Policy Executor
    participant SS  as State Store
    participant SN1 as SFU Node 1 (overloaded)
    participant SN2 as SFU Node 2 (target)
    participant C   as Migrating Client

    NHM->>NHM: CPU(SFU-1) > 85% for 30s
    NHM->>RM: RebalancingNeeded(node=SFU-1)

    RM->>PE: EvaluateRebalancing(cluster_snapshot)
    PE-->>RM: RebalancingPlan { migrate 20% of SFU-1 peers to SFU-2 }

    loop For each migration candidate (max 20% per wave)
        RM->>SN2: PrepareMigration(peer_id)
        SN2-->>RM: NewICECredentials
        RM->>SN1: EstablishRelayToTarget(peer_id, target=SFU-2)
        SN1->>SN2: Begin relay stream (pre-migration)
        RM->>GW: SignalICERestart(peer_id, new_node=SFU-2)
        GW->>C: ICERestartSignal
        C->>SN2: ICE restart + DTLS handshake
        Note over SN1, SN2: Drain window ~500ms — both nodes active
        RM->>SS: UpdatePlacement(peer → SFU-2) [Raft]
        RM->>SN1: TeardownPeer(peer_id)
    end
```

---

## Core Invariants

| ID | Invariant | Enforcement |
|---|---|---|
| I1 | **Hot path never blocks on control plane** — the forwarding loop reads only the Subscription Table snapshot pointer; no RPC, no lock | Subscription Table is an RCU atomic pointer; control plane writes only new snapshots |
| I2 | **Subscription Table updates are atomic** — subscribers either see the old plan or the new plan; never a partial transition | Table is replaced via `Arc::swap` or equivalent atomic pointer swap |
| I3 | **Relay depth ≤ 2 hops** — publisher node → optional relay node → subscriber node | Enforced by the platform relay graph builder; not a policy surface |
| I4 | **Relay only carries subscribed tracks** — a relay stream from node A to node B exists only if at least one subscriber on B is subscribed to a publisher on A | Subscription Engine prunes relay streams when the last subscriber unsubscribes |
| I5 | **Policy functions are pure** — they receive inputs and return a decision; no I/O, no side effects | Policy Executor enforces a 50 ms timeout; panics are caught and a safe default is used |
| I6 | **Node failures use client reconnection, not state migration** — DTLS/SRTP state cannot be exported from a dead node | ICE restart is the only recovery mechanism; platform design must achieve < 2 s reconnection |
| I7 | **Room placement writes are linearizable** — every control plane instance sees a consistent view of room ownership | All placement writes go through the Raft strong tier of the Cluster State Store |
| I8 | **SSRC rewriting preserves subscriber-side sequence continuity** — when the forwarding layer switches simulcast source, it rewrites the SSRC and adjusts sequence numbers | SSRC rewriter is part of the fixed data plane; not a policy surface |

---

## Concurrency & Threading Model

### Per-Node Thread Architecture

| Thread / Pool | Count | Responsibility |
|---|---|---|
| **Async Runtime** (Tokio) | `num_cpus` workers | Accept UDP, drive ICE/DTLS state machines, push to forwarding |
| **Forwarding hot path** | Dedicated ring-per-core (or Tokio task per SSRC fan-out group) | SRTP decrypt → router → SRTP re-encrypt; minimize cross-core sharing |
| **QUIC Relay** (quinn) | Tokio-managed I/O tasks | Stream multiplexing, CC feedback, relay packet dispatch |
| **Control plane gRPC client** | 1 Tokio task | Subscription Table updates from Control Plane; applies new snapshot atomically |
| **RTCP Engine** | 1 Tokio task per session | TWCC aggregation, PLI/FIR generation, NACK retransmission |
| **Health heartbeat** | 1 Tokio task | Sends heartbeats to the Node Health Monitor |

### Design Options Considered

| Option | Pros | Cons | Decision |
|---|---|---|---|
| **RCU Subscription Table** | Forwarding thread zero-cost read; control plane decoupled | Slightly more complex update logic in control plane | ✅ v1 |
| Mutex per Subscription Table | Simple | Forwarding thread may wait for control plane update; latency spikes | ❌ |
| Lock-free per-SSRC routing | Maximum forwarding parallelism | High implementation complexity; SSRC churn complicates maintenance | Deferred v2 |
| Shared memory between control/data plane | Lowest latency for updates | Requires unsafe Rust or C; defeats isolation | ❌ |

---

## Bandwidth & Congestion Control Architecture

```mermaid
flowchart TB
    subgraph Layer1["Layer 1: Publisher → SFU (sender-side BWE)"]
        TWCC["SFU sends TWCC feedback\nPublisher's GCC/RMCAT adjusts bitrate + layer"]
    end

    subgraph Layer2["Layer 2: SFU → Subscriber (receiver-side allocation)"]
        HINT["LayerHintPolicy recommends simulcast layer"]
        GATE["Data plane gates packets to matching layer"]
        REMB["REMB / TWCC from subscriber feeds back"]
    end

    subgraph Layer3["Layer 3: SFU → SFU relay (inter-node CC)"]
        QUIC_CC["QUIC built-in CC (BBR / CUBIC)\nPer-stream backpressure"]
    end

    Layer1 --> Layer2 --> Layer3
```

The `LayerHintPolicy` policy hook is **advisory only**. It returns a recommended simulcast layer. The data plane enforces the recommendation — but may override it downward if subscriber TWCC/REMB feedback indicates the link cannot support that layer.

---

## Cluster Management

### Node Health State Machine

```mermaid
stateDiagram-v2
    [*] --> Alive : Node registers + first heartbeat
    Alive --> Suspect : 3 missed heartbeats (3 s)
    Suspect --> Alive : Heartbeat received
    Suspect --> Dead : 2 more missed heartbeats (2 s)
    Dead --> [*] : Failure recovery triggered\nRooms migrated · Raft record updated
```

| Property | Value |
|---|---|
| Heartbeat interval | 1 s |
| Suspect threshold | 3 missed heartbeats |
| Dead threshold | 5 missed heartbeats total (~5 s) |
| Gossip propagation | O(log N) rounds; ~1–3 s for 50-node cluster |
| Raft involvement | Only to write the Dead record + update room placement |

### Room Placement Topology

```mermaid
flowchart TB
    subgraph Small["Small Room (≤ 8 peers) — co-location"]
        N1A["SFU Node 1\nAll peers P1–P4\nZero inter-node relay"]
    end

    subgraph Large["Large Room (> 8 peers) — multi-node"]
        N2A["SFU Node A\nP1, P2, P3"]
        N2B["SFU Node B\nP4, P5, P6"]
        N2C["SFU Node C\nP7, P8 ..."]
        N2A -- "QUIC relay" --> N2B
        N2B -- "QUIC relay" --> N2C
        N2A -- "QUIC relay" --> N2C
    end

    subgraph Hub["Very Large Room — hub model"]
        HUB["Hub SFU Node\n(relay hub)"]
        HA["Node A"]
        HB["Node B"]
        HC["Node C"]
        HA -- "QUIC" --> HUB
        HB -- "QUIC" --> HUB
        HC -- "QUIC" --> HUB
    end
```

The CascadeRoutingPolicy determines the relay topology. For very large rooms, a hub model limits relay connections to O(N) instead of O(N²).

---

## Configuration Reference

All configuration is provided via a TOML file. Key sections:

| Section | Key Parameters |
|---|---|
| `[node]` | `node_id`, `role`, `advertise_addr`, `region`, `data_center` |
| `[ice]` | `stun_servers`, `turn_servers`, `udp_port_range` |
| `[dtls]` | `certificate_path`, `private_key_path`, `fingerprint_algorithm` |
| `[relay]` | `quic_port`, `max_streams_per_connection`, `cc_algorithm` (`bbr`/`cubic`) |
| `[control_plane]` | `endpoint`, `heartbeat_interval_ms`, `subscription_table_update_timeout_ms` |
| `[state_store]` | `raft_peers`, `gossip_peers`, `gossip_fanout`, `hot_tier_ttl_ms` |
| `[policy_executor]` | `endpoint`, `timeout_ms` (default `50`), `fallback` (`last_good`/`builtin_default`) |
| `[room]` | `default_placement_strategy` (`co_location`/`geo_aware`/`latency_weighted`), `co_location_threshold` (default `8`) |
| `[forwarding]` | `nack_buffer_ms`, `jitter_buffer_ms`, `max_ssrc_remapping_age_ms` |
| `[rebalancing]` | `cpu_threshold_pct` (default `85`), `trigger_window_secs` (default `30`), `max_migration_pct` (default `20`) |
| `[observability]` | `metrics_addr`, `tracing_endpoint`, `log_level` |

---

## Design Decision Log

| # | Decision | Choice | Alternatives | Rationale |
|---|---|---|---|---|
| D1 | Data/control coupling | RCU Subscription Table | Shared mutex, message passing | Forwarding thread has zero-latency reads; decouples planes completely |
| D2 | Inter-SFU relay protocol | QUIC (quinn) | Raw UDP+app-CC, TCP | Multiplexed streams, built-in CC, no HOL blocking, connection migration |
| D3 | Cluster state model | Raft strong tier + SWIM gossip hot tier | Pure Raft, pure gossip, etcd only | Placement writes need linearizability; hot reads need < 5 ms; gossip satisfies both |
| D4 | Policy isolation | Separate process, gRPC interface, 50 ms timeout | In-process trait objects, WASM sandbox | Process boundary prevents policy panics from crashing the forwarding engine |
| D5 | Default placement | Co-location < 8 peers; geo-aware above | Always geo-aware, always co-locate | Co-location = zero relay cost for small rooms; geo-aware scales beyond single node |
| D6 | Subscription model | Lazy / policy-driven | Eager O(N²) | 100-participant room would create 10,000 subscription entries under eager approach |
| D7 | Node failure recovery | Client ICE restart | Server-side DTLS/SRTP state migration | Dead node cannot participate in state export; ICE restart is the only correct mechanism |
| D8 | Cascade relay depth | Platform-enforced max 2 hops | Configurable per policy | Each hop adds latency; bounding at 2 limits worst-case publisher→subscriber path |
| D9 | Relay fan-out | Subscription-aware relay only | Flood to all nodes in room | Eliminates wasted inter-node bandwidth; relay streams torn down when last subscriber leaves |
| D10 | Simulcast layer control | Policy hint + data-plane enforcement | Policy chooses final layer | Network conditions (TWCC feedback) trump policy recommendations; data plane has ground truth |
| D11 | Rebalancing pace | Max 20% per wave, backoff between waves | Migrate all at once | ICE restart takes 200–800 ms and is user-visible; waves limit concurrent disruption |

---

## Implementation Checklist

### Phase 0 — Single SFU Node

- [ ] ICE agent: STUN binding, candidate gathering, connectivity checks
- [ ] DTLS state machine: handshake, key material derivation
- [ ] SRTP encrypt/decrypt (AES-GCM, AES-CM)
- [ ] RTP Router: SSRC demux, Subscription Table RCU load, packet dispatch
- [ ] Subscription Table: RCU atomic pointer, EgressEntry schema
- [ ] SSRC rewriter: rewrite SSRC on egress, maintain sequence continuity
- [ ] Simulcast layer gate: drop packets not matching target layer config
- [ ] NACK buffer: buffer last N ms of sent packets; retransmit on NACK
- [ ] PLI/FIR: generate on layer switch or keyframe request
- [ ] TWCC feedback: aggregate transport-wide CC feedback, send to publisher
- [ ] Signal Gateway: WebSocket / gRPC signaling server, JWT auth, rate limiting

### Phase 1 — Control Plane Skeleton

- [ ] Room Manager: room create/destroy, participant join/leave
- [ ] Subscription Engine: compute plans, push SubscriptionTable snapshots to SFU nodes
- [ ] Cluster State Store: etcd or openraft integration for strong tier
- [ ] Policy Executor: gRPC interface, default PlacementPolicy (co-location), default SubscriptionPolicy (eager small room)
- [ ] Node Health Monitor: heartbeat track + failure declaration

### Phase 2 — Multi-Node and Relay

- [ ] Inter-SFU QUIC relay: connection manager, per-track stream lifecycle
- [ ] Subscription-aware relay: relay only tracks with active remote subscribers
- [ ] CascadeRoutingPolicy: default direct-path implementation
- [ ] Multi-node room topology in Room Manager
- [ ] Relay stream establishment / teardown orchestration in Subscription Engine

### Phase 3 — Rebalancing and Fault Tolerance

- [ ] SWIM gossip: node membership, failure detection (AP tier)
- [ ] Hot tier cache: gossip-propagated room topology, TTL-based invalidation
- [ ] ICE migration path: pre-establish relay → ICE restart → cutover → drain → teardown
- [ ] RebalancingPolicy: default CPU-threshold trigger, 20% wave limit
- [ ] EvictionPolicy: default (evict idle peers first)
- [ ] Node Dead → client reconnect signal path end-to-end

### Phase 4 — Policy Framework Hardening

- [ ] Policy Executor process isolation: separate binary, gRPC over loopback
- [ ] Timeout enforcement: 50 ms hard deadline, fallback to `last_good` or `builtin_default`
- [ ] Panic recovery: catch panics in policy gRPC server, return error to control plane
- [ ] Per-call tracing: OpenTelemetry spans for every policy invocation
- [ ] Hot-reload: Policy Executor restart without control plane restart

### Phase 5 — Scale and Optimization

- [ ] AES-NI acceleration: ensure ring / aws-lc-rs uses hardware AES path
- [ ] io_uring for UDP I/O: batch syscalls for high-packet-rate SFU nodes
- [ ] Advanced placement: latency-weighted gravity scoring with inter-node RTT matrix
- [ ] Cascade relay tree optimization: hub model for very large rooms

---

## Open Questions

| # | Question | Impact |
|---|---|---|
| Q1 | **Policy hot-reload granularity** — should individual policy traits be hot-reloadable independently, or only all at once as one executor restart? | Medium |
| Q2 | **Inter-node RTT matrix** — how frequently should nodes probe each other for the latency-weighted gravity placement policy? How is this stored in the state store? | High (affects advanced placement) |
| Q3 | **Relay CC feedback** — should TWCC feedback from subscribers flow back through the relay to the publisher, or should relay CC be siloed? | High (affects publisher bitrate adaptation) |
| Q4 | **Large room hub selection** — should the hub node be chosen by PlacementPolicy or CascadeRoutingPolicy? | Medium |
| Q5 | **DTLS session resumption** — can DTLS session tickets be used to speed up ICE restart reconnection below 200 ms? | Medium |
| Q6 | **Replication factor** — should the control plane support hot-standby Control Plane instances with automatic failover, or is manual restart acceptable for v1? | High (availability) |

---

## Future Work

- **io_uring + kernel bypass** — batch UDP I/O for very high packet-rate SFU nodes
- **Region-aware hub placement** — choose relay hub nodes in the geographic center of participants
- **End-to-end encryption (E2EE)** — pass-through of client-encrypted payloads (insertable streams model)
- **Adaptive simulcast** — machine-learning layer selection hints based on historical subscriber bandwidth patterns
- **SFU-to-SFU federation** — relay between independent cluster deployments for global CDN-style distribution
- **Prometheus + Grafana dashboard** — pre-built operational dashboard for SFU metrics
- **Admin CLI** — `sfuctl` command for cluster inspection and management

---

## Related Documents

| Document | Description |
|---|---|
| [components.md](./components.md) | Detailed per-component specifications |
| [data-plane/forwarding.md](./data-plane/forwarding.md) | RTP forwarding engine and Subscription Table |
| [data-plane/relay.md](./data-plane/relay.md) | Inter-SFU QUIC relay protocol |
| [control-plane/room-manager.md](./control-plane/room-manager.md) | Room lifecycle and placement |
| [control-plane/subscription-engine.md](./control-plane/subscription-engine.md) | Subscription routing and plan application |
| [control-plane/state-store.md](./control-plane/state-store.md) | Cluster state store schema and consistency model |
| [policy/framework.md](./policy/framework.md) | Policy customization framework |
