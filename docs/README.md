# SFU Cluster Platform — Documentation

> **Version:** 0.1 (Draft) · **Last Updated:** 2026-04-23

Welcome to the SFU Cluster Platform documentation. This project is a **backend-only**, distributed Selective Forwarding Unit (SFU) cluster for real-time audio/video communication built in Rust. It provides a highly optimized media forwarding core, a control plane for room placement and participant routing, and a clean policy framework that lets engineers customize routing algorithms without touching the media hot path.

---

## Quick Navigation

```mermaid
flowchart TB
    README["📖 docs/README.md\nYou are here — documentation index"]

    README --> ARCH["🏛 architecture.md\nC4 model: Context → Containers → Components\nData flows · Invariants · Concurrency\nDesign decisions · Configuration"]

    README --> COMP["⚙️ components.md\nDetailed spec for every component:\nSignal Gateway · Room Manager · Subscription Engine\nPolicy Executor · Node Health Monitor · Cluster Admin"]

    README --> EVT["⚡ event-architecture.md\nAll async event buses · Channel types\nTransport → Forwarding · Raft → SE\nRoom events · Node deaths · Hot-path exceptions"]

    README --> DPGroup["📡 data-plane/"]
    DPGroup --> FWD["forwarding.md\nRTP/RTCP forwarding engine\nSubscription Table (RCU) · SRTP · NACK/PLI\nSimulcast layer gating · SSRC rewriting"]
    DPGroup --> RELAY["relay.md\nInter-SFU relay protocol\nQUIC connection model · Packet framing\nCC feedback · SSRC handling · Failure modes"]

    README --> CPGroup["🎛 control-plane/"]
    CPGroup --> RM["room-manager.md\nRoom lifecycle · Placement algorithms\nMulti-node rooms · Cascade topology\nFailover and migration"]
    CPGroup --> SE["subscription-engine.md\nSubscription routing · Eager vs lazy\nFan-out semantics · Plan application"]
    CPGroup --> SS["state-store.md\nTwo-tier state: Raft + Gossip\nKey namespaces · Schema · Write paths\nConsistency boundaries · Failure modes"]

    README --> POLGroup["🔌 policy/"]
    POLGroup --> FRM["framework.md\nCustomizable policy traits\nFixing vs customizable surface\nPolicy isolation · Timeout enforcement\nObservability hooks"]
```

---

## Document Map

### Core Architecture

| Document | What to read it for |
|---|---|
| [architecture.md](./architecture.md) | **Start here.** Full system overview using the C4 model. Understand system boundaries, data/control plane separation, all data flows, core invariants, concurrency model, design decisions, and configuration. |
| [components.md](./components.md) | Deep-dive into each control-plane component. Read when implementing or debugging a specific service. |
| [event-architecture.md](./event-architecture.md) | All async event buses: `mpsc` vs `broadcast` choice rationale, every channel's producer/consumer, the packet demux flow, hot-path exceptions, and a checklist for adding new buses. Read before adding any new cross-subsystem interaction. |

### Data Plane

| Document | What to read it for |
|---|---|
| [data-plane/forwarding.md](./data-plane/forwarding.md) | The RTP/RTCP forwarding engine: subscription table RCU model, SRTP decrypt/re-encrypt, NACK/PLI/FIR, simulcast layer gating, SSRC rewriting. Read when implementing or reasoning about the media hot path. |
| [data-plane/relay.md](./data-plane/relay.md) | Inter-SFU relay protocol over QUIC. Packet framing, connection lifecycle, congestion control feedback loop, SSRC passthrough, bandwidth fan-out semantics, and failure handling. Read when implementing cross-node media routing. |

### Control Plane

| Document | What to read it for |
|---|---|
| [control-plane/room-manager.md](./control-plane/room-manager.md) | Room lifecycle: creation, placement, multi-node topology, cascade relay graph, participant migration, and node failure recovery. Read when implementing the Room Manager or designing placement policies. |
| [control-plane/subscription-engine.md](./control-plane/subscription-engine.md) | How subscription plans are computed and applied to SFU nodes. Eager vs. lazy subscription semantics, fan-out relay optimization, and subscription plan versioning. |
| [control-plane/state-store.md](./control-plane/state-store.md) | Two-tier cluster state architecture. Raft strong tier for placement writes; gossip hot tier for fast reads. All key namespaces, data schemas, write paths, TTLs, and failure modes. |

### Policy Framework

| Document | What to read it for |
|---|---|
| [policy/framework.md](./policy/framework.md) | The customization surface for product engineers. All six policy traits, their inputs, output contracts, timeout guarantees, isolation model, and observability hooks. Read before writing any policy code. |

---

## Key Concepts at a Glance

### What is an SFU?

A **Selective Forwarding Unit** receives RTP media streams from publishers and forwards them to subscribers — without mixing or transcoding. The SFU node is a packet router, not a media processor. The intelligence is in **what to forward, to whom, at what quality level** — that is the control plane's job.

### Data Plane vs. Control Plane

```mermaid
flowchart TB
    subgraph CP["Control Plane  (milliseconds–seconds)"]
        RM["Room Manager"]
        SE["Subscription Engine"]
        PE["Policy Executor"]
        SS["State Store"]
    end

    subgraph DP["Data Plane  (microseconds)"]
        FWD["RTP Forwarding Engine"]
        ST["Subscription Table\n(RCU — read-only on hot path)"]
        RELAY["Inter-SFU Relay\n(QUIC streams)"]
    end

    CP -- "atomic snapshot push" --> ST
    ST -- "lock-free read" --> FWD
```

The control plane **never blocks the forwarding hot path**. Decisions are pushed as atomic snapshots into the Subscription Table. The forwarding engine reads the current snapshot pointer without locks.

### Room Topology Model

```mermaid
flowchart TB
    SG["Signal Gateway\n(WebSocket / gRPC)"]

    subgraph Cluster["SFU Cluster"]
        N1["SFU Node 1\nRoom A · participants P1, P2"]
        N2["SFU Node 2\nRoom A · participants P3, P4"]
        N3["SFU Node 3\nRoom B · participants P5, P6"]
        N1 -- "QUIC relay" --> N2
    end

    SS["Cluster State Store\n(Raft + Gossip)"]
    PE["Policy Executor\n(pluggable)"]

    SG --> Cluster
    SS --> Cluster
    PE --> SS
```

- **Signal Gateway** authenticates clients and forwards signaling to the Room Manager
- **SFU nodes** terminate ICE/DTLS/SRTP from clients; forward RTP on the hot path
- **Inter-node relay** (QUIC) carries media between nodes for multi-node rooms
- **Cluster State Store** is the single source of truth for placement decisions
- **Policy Executor** is an isolated process implementing customizable routing algorithms

### The Subscription Table

The single interface between the control plane and the data plane. For each publisher SSRC on a node, it maps to a list of egress tuples:

```
(subscriber_transport, simulcast_config, max_bitrate, active_flag)
```

Updated atomically via RCU (Read-Copy-Update). Forwarding threads hold a shared reference to the current version; the control plane atomically swaps in a new snapshot. Zero locks on the hot path.

---

## Implementation Phases

| Phase | Focus | Status |
|---|---|---|
| **Phase 0** | Single SFU node: ICE · DTLS · SRTP · RTP forwarding · local Subscription Table · Signal Gateway | 🔲 Not started |
| **Phase 1** | Control plane skeleton: Room Manager · Subscription Engine · Cluster State Store (etcd) · default policies | 🔲 Not started |
| **Phase 2** | Multi-node and relay: QUIC inter-SFU relay · cascade routing · subscription-aware relay fan-out | 🔲 Not started |
| **Phase 3** | Rebalancing and fault tolerance: health monitoring · ICE migration path · node failure recovery | 🔲 Not started |
| **Phase 4** | Policy framework hardening: Policy Executor isolation · timeout enforcement · hot-reload · tracing | 🔲 Not started |
| **Phase 5** | Scale and optimization: gossip hot tier · hw offload (AES-NI) · advanced placement algorithms | 🔲 Not started |

---

## Design Decisions (Summary)

| # | Decision | Choice | Why |
|---|---|---|---|
| D1 | Data/control plane coupling | Subscription Table RCU | Forwarding thread never blocks on control decisions |
| D2 | Inter-SFU relay protocol | QUIC | Stream multiplexing, built-in CC, no HOL blocking, connection migration |
| D3 | Control plane state model | **CP + AP hybrid** — Raft (placement writes) · Gossip (hot reads + health) | Placement needs linearizable writes; reads need low latency |
| D4 | Policy execution model | Isolated process, pure functions, 50 ms timeout | Policy bugs must not crash the forwarding engine |
| D5 | Default room placement | Co-location for < 8 peers, geo-aware above threshold | Zero relay for small rooms; scales gracefully |
| D6 | Subscription model | Lazy / policy-driven | O(N²) eager subscriptions don't scale past ~8 participants |
| D7 | Node failure recovery | Client ICE restart (not state migration) | DTLS/SRTP state cannot be exported from a dead node |
| D8 | Cascade relay depth | Platform-enforced max 2 hops | Bounding latency amplification; not a policy surface |
| D9 | Relay fan-out semantics | Subscription-aware (relay only tracks with active subscribers on destination) | Eliminates wasted inter-node bandwidth |
| D10 | Simulcast layer selection | Policy hint → data plane enforcement | Policy cannot override network-driven layer decisions |
| D11 | Rebalancing migration pace | Max 20% of node participants per wave | ICE restart is user-visible; limit disruption |

Full rationale: [architecture.md § Design Decision Log](./architecture.md#design-decision-log)

---

## Frequently Asked Questions

**Q: Why is the data plane not customizable?**
The RTP forwarding core handles SRTP decrypt, SSRC remapping, NACK/FIR/PLI, TWCC feedback aggregation, and simulcast layer gating. These are timing-critical, correctness-critical paths. Policy bugs in these paths cause packet loss, security failures, or latency spikes for all participants. The control plane provides clean hook points — the data plane is the engine, not the policy.

**Q: Can a single room span multiple SFU nodes?**
Yes — this is by design for large rooms or geo-distributed participants. The Room Manager places participants across nodes based on the active `PlacementPolicy`. The Subscription Engine ensures inter-node relay streams are established only for tracks with active subscribers on the destination node. See [control-plane/room-manager.md](./control-plane/room-manager.md).

**Q: What happens when an SFU node crashes?**
The Node Health Monitor detects the failure within ~3 seconds (missed heartbeats). The Room Manager marks the node FAILED in the Raft store and signals all clients connected to that node to perform an ICE restart. Clients reconnect to a new node selected by the `PlacementPolicy`. Other participants on live nodes are unaffected. See [components.md § Node Health Monitor](./components.md#node-health-monitor).

**Q: Why QUIC for the inter-SFU relay?**
QUIC provides stream multiplexing (one connection per node-pair, N streams inside), built-in congestion control (prevents relay from saturating inter-node links), low-overhead TLS, and connection migration. Unlike TCP, it avoids head-of-line blocking — a lost relay packet does not stall subsequent media packets. See [data-plane/relay.md](./data-plane/relay.md).

**Q: Why not use Raft for all cluster state?**
The Raft strong tier is only used for writes that require linearizability: room placement decisions, node registration, and failure records. Fast reads (which SFU nodes perform constantly to check room topology) use the gossip hot tier — propagated in O(log N) rounds with ~100 ms worst-case staleness. Using Raft for all reads would add 10–50 ms per read under typical cluster sizes and create a leader bottleneck. See [control-plane/state-store.md](./control-plane/state-store.md).

**Q: How do policies get applied to a running cluster?**
The Policy Executor is a separate process that implements a gRPC interface consumed by the control plane. Policies can be hot-reloaded by restarting the executor — the control plane detects the reconnection and resumes calls. Until reconnection, the last-known-good policy result or a safe built-in default is used. See [policy/framework.md](./policy/framework.md).

**Q: What is the maximum room size per node?**
This is a function of the node's CPU, RAM, and network capacity. A typical SFU node on a 16-core machine with AES-NI can handle ~500 concurrent RTP streams at 1 Mbps each (500 Mbps egress). Large rooms spread participants across nodes — the `PlacementPolicy` is responsible for detecting and responding to capacity limits. See [data-plane/forwarding.md](./data-plane/forwarding.md#resource-limits).
