# SFU Cluster — Inter-SFU Relay Protocol

> **Related:** [architecture.md](../architecture.md) · [control-plane/subscription-engine.md](../control-plane/subscription-engine.md)
> **Version:** 0.1 (Draft)

This document specifies the inter-SFU relay protocol: how media is transported between SFU nodes when a publisher and subscriber live on different nodes in the cluster. This is a **fixed protocol** — not a policy surface.

---

## Table of Contents

1. [Why a Relay Layer Exists](#why-a-relay-layer-exists)
2. [Protocol Choice: QUIC](#protocol-choice-quic)
3. [Connection Model](#connection-model)
4. [Stream Lifecycle](#stream-lifecycle)
5. [Packet Framing](#packet-framing)
6. [SSRC Handling](#ssrc-handling)
7. [Congestion Control and Backpressure](#congestion-control-and-backpressure)
8. [Relay Fan-out Semantics](#relay-fan-out-semantics)
9. [Failure Modes and Recovery](#failure-modes-and-recovery)
10. [Bandwidth Amplification Analysis](#bandwidth-amplification-analysis)

---

## Why a Relay Layer Exists

When a publisher (P) and a subscriber (S) are on different SFU nodes, the publisher's RTP packets cannot use the standard local Subscription Table path. Instead:

```
Publisher → SFU-A (local decrypt + route) → [relay] → SFU-B → Subscriber
```

This relay layer is necessary whenever:

1. A participant is placed on a different node from the publisher (geo-aware placement, capacity overflow)
2. A multi-node room has publishers and subscribers on different nodes
3. A participant migrates to a new node during rebalancing (temporary relay during drain window)

The relay path adds latency. Bounding its depth is a platform invariant (max 2 hops). See [architecture.md § Core Invariants](../architecture.md#core-invariants).

---

## Protocol Choice: QUIC

| Requirement | Why QUIC Satisfies It |
|---|---|
| **No TCP HOL blocking** | A lost relay packet does not stall subsequent RTP packets — loss is isolated to the retransmit queue of the specific QUIC stream |
| **Stream multiplexing** | One QUIC connection per node-pair; N streams inside (one per forwarded SSRC) — no extra handshake overhead per track |
| **Built-in congestion control** | BBR or CUBIC applied per-connection; prevents relay from saturating inter-node links without an application-layer CC layer |
| **Built-in encryption** | TLS 1.3 over QUIC; payload is already SRTP-encrypted so no double-encrypt is needed — QUIC TLS only protects the transport headers |
| **Connection migration** | If a relay node's IP changes (e.g. failover, maintenance), QUIC connection migration avoids a full reconnect |
| **Low handshake overhead** | 1-RTT for new connections (0-RTT for reconnects with session tickets) |

**Why not raw UDP with app-CC?** Possible, but requires implementing a congestion controller (e.g. RMCAT/SCReAM) from scratch. Higher implementation risk, harder to debug.

**Why not gRPC (HTTP/2)?** gRPC adds serialization overhead and framing complexity for a binary blob (RTP packets). QUIC with custom framing is lower overhead.

**Implementation:** Use [quinn](https://github.com/quinn-rs/quinn) (Rust QUIC implementation).

---

## Connection Model

```mermaid
flowchart LR
    subgraph NodeA["SFU Node A"]
        CM_A["Relay Connection Manager"]
        Pool_A["Connection Pool\nmax 1 QUIC conn per peer node"]
    end

    subgraph NodeB["SFU Node B"]
        CM_B["Relay Connection Manager"]
    end

    subgraph NodeC["SFU Node C"]
        CM_C["Relay Connection Manager"]
    end

    CM_A --> Pool_A
    Pool_A -- "QUIC connection A→B\n(established on first relay request)" --> CM_B
    Pool_A -- "QUIC connection A→C\n(established on first relay request)" --> CM_C
```

**One connection per node-pair.** All relay streams between two nodes share one QUIC connection. This means:
- One TLS handshake per node-pair (amortized)
- One CC loop per node-pair (prevents per-stream CC thrash)
- Streams inside the connection are independent — a stalled stream does not block others

**Connection establishment:** Lazy — the Relay Manager opens a connection only when the first relay stream is requested for a given peer node. Idle connections are kept alive with QUIC keepalives (PING frames) and closed after a configurable idle timeout.

---

## Stream Lifecycle

Each forwarded SSRC gets one bidirectional QUIC stream inside the connection between the publisher's node and the subscriber's node.

```mermaid
stateDiagram-v2
    [*] --> Opening : Subscription Engine: first subscriber on remote node subscribes to this SSRC
    Opening --> Active : QUIC stream OPEN_BI accepted by peer
    Active --> Active : RTP packets flowing
    Active --> Draining : Last subscriber on peer node unsubscribes
    Draining --> Closed : Drain window expires (500ms) — no in-flight packets
    Closed --> [*]

    Active --> Stalled : Backpressure from remote (QUIC flow control limit reached)
    Stalled --> Active : Remote drains its buffer — flow credit restored
    Stalled --> Failed : Backpressure persists > 2s (remote node overloaded)
    Failed --> [*] : Notify Subscription Engine · potentially reroute

    Active --> Expired : No SE renewal received within 20s deadline
    Expired --> [*] : RELAY_FIN sent autonomously · Subscription Engine notified
```

**Stream ID assignment:** The Relay Manager assigns stream IDs internally. The peer node associates each stream with a (publisher_node, SSRC) tuple via the relay packet header.

---

## Packet Framing

RTP packets are framed inside QUIC streams with a minimal header. QUIC handles framing at the transport level (length + stream ID), so the relay header only needs to carry metadata that the peer node needs to route the packet into its local Subscription Table.

```
Relay Packet Format (inside QUIC stream):
┌───────────────────────────────────────────────────────────┐
│  Header (12 bytes)                                        │
│  ┌──────────┬──────────┬──────────┬────────────────────┐  │
│  │  Version │  Flags   │   SSRC   │   PayloadLength    │  │
│  │  1 byte  │  1 byte  │  4 bytes │     4 bytes        │  │
│  └──────────┴──────────┴──────────┴────────────────────┘  │
│  ┌────────────────────┐                                   │
│  │   PeerId (sender)  │  (peer who published this SSRC)   │
│  │   2 bytes          │                                   │
│  └────────────────────┘                                   │
├───────────────────────────────────────────────────────────┤
│  Payload (variable)                                       │
│  SRTP-encrypted RTP packet (passed through verbatim)     │
└───────────────────────────────────────────────────────────┘

Total overhead: 12 bytes per packet
```

**Version** (1 byte): relay protocol version. Current: `0x01`.

**Flags** (1 byte):
- Bit 0: `RELAY_FIN` — sender is closing this stream; receiver should drain and close
- Bit 1: `KEYFRAME` — this packet contains a keyframe (hint for receiver-side scheduling)
- Bits 2–7: reserved

**SSRC** (4 bytes): the SSRC of the publisher's stream as seen on the publishing node. This is the key into the peer node's Subscription Table.

**PayloadLength** (4 bytes): byte length of the SRTP payload following the header.

**PeerId** (2 bytes): internal peer ID of the publisher (used by the peer node to resolve subscription table entries even if SSRC alone is ambiguous after remote node SSRC remapping).

**No RTCP in relay stream.** RTCP (NACK, PLI, TWCC) is handled locally on each node relative to its direct peer connections. TWCC feedback from subscribers on Node B is generated by Node B using local packet arrival times — it does not depend on relay timing.

---

## SSRC Handling

### Passthrough (Publisher Side to Relay)

On Node A (publisher's node), after SRTP decrypt and before SSRC rewriting, the raw publisher SSRC is forwarded into the relay stream. **No SSRC rewriting happens on the relay stream.**

```
Publisher → SFU-A (decrypt) → relay stream SSRC=42 → SFU-B
```

### SSRC Rewriting (Subscriber Side)

On Node B (subscriber's node), the router receives the relay packet, looks up `SSRC=42` in its local Subscription Table (which was populated by the Subscription Engine), and re-encrypts with subscriber-specific SRTP keys. At this point, **SSRC rewriting happens** — the SSRC is rewritten per-subscriber to ensure sequence continuity if the relay source ever changes:

```
SFU-B receives relay SSRC=42 → routes to subscriber → rewrite SSRC=7001 (stable subscriber-side SSRC) → SRTP encrypt → UDP to subscriber
```

This means the subscriber always sees a stable SSRC regardless of which relay path was used, enabling smooth relay path failover.

---

## Congestion Control and Backpressure

### Layer 3: QUIC CC (Inter-node)

QUIC's BBR or CUBIC congestion controller governs the sending rate of the relay connection. If the inter-node link is saturated, QUIC reduces the send rate and the relay stream's send buffer grows.

```mermaid
flowchart LR
    SFU_A["SFU Node A\nSending relay traffic"] -->|"QUIC BBR\n(CC governs rate)"| SFU_B["SFU Node B\nReceiving relay traffic"]
    SFU_B -->|"ACK frames + loss signals\n(QUIC feedback)"| SFU_A
```

### Backpressure Into the Forwarding Engine

If the QUIC send buffer for a relay stream is full (remote is slow), the Relay Manager applies backpressure:

1. Relay stream enters `Stalled` state
2. New relay packets for that SSRC are **dropped** (RTP is already loss-tolerant — subscribers will NACK)
3. If stalled > 2 s → declare relay stream `Failed` → notify Subscription Engine → potentially reroute via `CascadeRoutingPolicy`

**Why drop rather than buffer?** Buffering relay packets would introduce unbounded latency amplification. A 1-second relay buffer means subscribers receive 1-second-old audio — worse than packet loss. RTP's NACK and PLC (Packet Loss Concealment) handle transient relay loss gracefully.

---

## Relay Fan-out Semantics

A critical invariant: **relay streams are established only for SSRCs that have at least one active subscriber on the destination node.**

```mermaid
flowchart TB
    subgraph NA["SFU Node A"]
        P1["Publisher P1\nSSRC=101, 102"]
        P2["Publisher P2\nSSRC=201"]
    end

    subgraph NB["SFU Node B"]
        S1["Subscriber S1\n(subscribed to P1 only)"]
    end

    subgraph NC["SFU Node C"]
        S2["Subscriber S2\n(subscribed to P1 + P2)"]
    end

    P1 -- "relay SSRC=101,102 → B" --> NB
    P1 -- "relay SSRC=101,102 → C" --> NC
    P2 -- "relay SSRC=201 → C" --> NC
    P2 -. "NO relay to B\n(no subscriber for P2 on B)" .-> NB
```

The Subscription Engine is responsible for establishing and tearing down relay streams. It computes the set of (publisher_node, subscriber_node, SSRC) triples that need relay, diffs against the current relay graph, and issues `OpenRelayStream` / `CloseRelayStream` commands to the Relay Manager.

### Fan-out Bandwidth Formula

```
Relay bandwidth for SSRC_i =
    bitrate(SSRC_i) × |{nodes with active subscribers for SSRC_i}|

Total relay bandwidth on node A =
    sum over all publisher SSRCs on A of the above
```

In the best case (all participants on the same node): 0 relay bandwidth.
In the worst case (each participant on a different node, all subscribe to all): O(N²) relay bandwidth — the argument for hub topology at large room sizes.

---

## Failure Modes and Recovery

### Relay Connection Failure

| Failure | Detection | Recovery |
|---|---|---|
| Peer node unreachable (network partition) | QUIC idle timeout (default 10 s) | Relay Manager closes all streams for that connection; notifies Subscription Engine; Subscription Engine calls CascadeRoutingPolicy for alternate path |
| Peer node declared Dead by NHM | NHM → Room Manager → Subscription Engine | Subscription Engine tears down all relay streams to dead node immediately (no idle timeout wait) |
| Transient packet loss on relay link | QUIC NACK+retransmit handles internally | No action needed; CC adjusts rate |
| Relay stream stalled > 2 s | Relay Manager internal timer | Stream declared Failed; Subscription Engine notified |

### Relay Reconnection

If a relay connection fails and the peer node is still alive (transient network issue):
1. Relay Manager attempts reconnection with exponential backoff: 100 ms → 200 ms → 400 ms → ... → 5 s cap
2. QUIC 0-RTT session ticket used if available (faster reconnect)
3. On reconnect, all relay streams for active subscriptions are re-opened automatically
4. Subscribers experience packet loss during the gap — handled by NACK/PLC on the subscriber's client

---

## Bandwidth Amplification Analysis

### Scenario A: Small room, co-located (2–8 participants, 1 node)

```
Relay bandwidth = 0
Intra-node cost = local Subscription Table lookup per packet (no network I/O)
```

### Scenario B: Medium room, 2 nodes (N participants split across 2 nodes)

```
Relay bandwidth ≈ (N/2) * avg_publisher_bitrate * 1
= each publisher's stream crosses once to the other node
```

For N=20, avg 1 Mbps per publisher:
```
= 10 * 1 Mbps * 1 = 10 Mbps relay bandwidth per direction
```

### Scenario C: Large room, full mesh of K nodes

```
Relay bandwidth = N * avg_publisher_bitrate * (K - 1) / K
```

For N=100 participants, K=5 nodes, 1 Mbps each:
```
= 100 * 1 Mbps * 0.8 = 80 Mbps total relay (distributed across 5 nodes = 16 Mbps per node)
```

### Scenario D: Very large room with hub model (K leaf nodes + 1 hub)

```
Relay bandwidth at hub = N * avg_publisher_bitrate * (K) [receive from all leaves]
                       + N * avg_publisher_bitrate * (K) [send to all leaves]
= 2 * N * avg_publisher_bitrate * K
```

Hub becomes the bottleneck. Hub selection (by CascadeRoutingPolicy) should prefer the highest-bandwidth node.

**Key takeaway:** Subscription-aware relay eliminates the case where a publisher's stream is relayed to a node with no subscribers. This is the single biggest lever for controlling relay bandwidth growth.
