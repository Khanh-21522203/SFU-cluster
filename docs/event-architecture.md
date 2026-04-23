# SFU Cluster Platform — Event-Driven Architecture

> **Version:** 0.1 · **Last Updated:** 2026-04-23 · **Status:** Current

This document describes how all components of the SFU Cluster communicate
through asynchronous events and channels rather than direct method calls.
Understanding this model is essential for extending any subsystem without
introducing tight coupling or blocking the media hot path.

---

## Table of Contents

1. [Design Philosophy](#design-philosophy)
2. [Event Buses Overview](#event-buses-overview)
3. [Transport Layer → Forwarding Engine](#1-transport-layer--forwarding-engine)
4. [Raft Commits → Subscription Engine](#2-raft-commits--subscription-engine)
5. [Room Events → Signal Gateway](#3-room-events--signal-gateway)
6. [Node Deaths → Health Monitor → Room Manager](#4-node-deaths--health-monitor--room-manager)
7. [Relay Stream Events → Audit Worker](#5-relay-stream-events--audit-worker)
8. [Gossip GC Ticker](#6-gossip-gc-ticker)
9. [Synchronous Hot-Path Exceptions](#synchronous-hot-path-exceptions)
10. [Channel Reference Table](#channel-reference-table)
11. [Adding a New Event Bus](#adding-a-new-event-bus)

---

## Design Philosophy

Every subsystem boundary in the SFU Cluster is crossed via an **async channel**:

- **Producers** fire-and-forget — they never block waiting for a consumer.
- **Consumers** run in their own `tokio::spawn` task — they process at their own pace.
- **Backpressure** is implicit: bounded channels push back to producers; unbounded channels are used only for fan-out buses where a slow consumer must not stall others.
- **No shared mutable state** crosses a subsystem boundary — only immutable event values.

The one exception is the **media hot path** (SRTP encrypt/decrypt), which runs
in-line on the UDP receive task to avoid an extra channel hop at high packet rates.
See [Synchronous Hot-Path Exceptions](#synchronous-hot-path-exceptions).

---

## Event Buses Overview

```mermaid
flowchart TB
    subgraph Transport["Transport Layer"]
        UDP["tokio::net::UdpSocket\n(recv_from loop)"]
        PTM["PeerTransportManager"]
        DtlsTask["DTLS State Machine\n(per-peer tokio task)"]
    end

    subgraph ForwardingEngine["Forwarding Engine"]
        Pipeline["ForwardingPipeline"]
        Router["RtpRouter"]
        SrtpPool["SrtpSessionPool"]
        SubTable["SubscriptionTableHandle\n(RCU Arc-swap)"]
    end

    subgraph ControlPlane["Control Plane"]
        Raft["Raft State Machine\n(openraft)"]
        SE["SubscriptionEngine"]
        RM["RoomManager"]
        NHM["NodeHealthMonitor"]
    end

    subgraph Gateway["Signal Gateway"]
        WS["WebSocket Sessions\n(per-peer tokio task)"]
    end

    subgraph Relay["Relay Layer"]
        RelayMgr["RelayConnectionManager"]
        RelayAudit["RelayAuditWorker"]
    end

    UDP -->|"STUN\nhandle_stun_any()"| PTM
    UDP -->|"DTLS\nhandle_dtls()"| PTM
    UDP -->|"RTP/RTCP\nprocess_rtp_rtcp()"| Pipeline

    PTM -->|"mpsc TransportEvent\nPeerAddrResolved\nDtlsEstablished\nTransportFailed"| EventLoop["Node Event Loop\n(tokio::spawn)"]

    EventLoop -->|"bind_peer_addr()"| PTM
    EventLoop -->|"update_peer_addr()"| SubTable
    EventLoop -->|"register_session()"| SrtpPool

    Raft -->|"broadcast RaftCommit"| SE
    SE -->|"gRPC push_tables()"| ForwardingEngine

    RM -->|"broadcast RoomEvent\nParticipantJoined\nParticipantLeft\nIceRestart"| WS

    NHM -->|"broadcast NodeDeath"| RM
    RelayMgr -->|"broadcast RelayStreamEvent"| RelayAudit
```

---

## 1. Transport Layer → Forwarding Engine

**Channel:** `mpsc::channel<TransportEvent>` (capacity: 256)
**Producer:** `PeerTransport` (DTLS state machine task, one per peer)
**Consumer:** Node-role event loop (`main.rs`, `tokio::spawn`)

### Events

| Event | Trigger | Consumer action |
|---|---|---|
| `PeerAddrResolved { transport_key, peer_addr }` | First successful STUN binding response | 1. `transport_mgr.bind_peer_addr()` — enables DTLS routing <br> 2. `table_handle.update_peer_addr()` — enables RTP egress to subscriber |
| `DtlsEstablished { transport_key, key_material }` | DTLS handshake completes | `srtp_pool.register_session()` — arms SRTP encrypt/decrypt |
| `TransportFailed { transport_key, reason }` | ICE timeout or DTLS error | Logged; session cleanup via gRPC `TeardownPeer` is caller's responsibility |

### Packet demux (synchronous, in UDP receive loop)

```
recv_from(buf) → classify_packet(buf)
    ├─ STUN  → PeerTransportManager::handle_stun_any()
    │            └─ parse USERNAME → ufrag → key lookup (O(1))
    │            └─ send STUN success response (fire-and-forget tokio::spawn)
    │            └─ on first binding: emit PeerAddrResolved
    │
    ├─ DTLS  → key_for_addr(src) → PeerTransportManager::handle_dtls()
    │            └─ feed bytes into DTLS engine channel
    │
    └─ RTP/  → key_for_addr(src) → ForwardingPipeline::process_rtp_rtcp()
       RTCP       └─ SRTP decrypt → parse → jitter buffer → router
```

### Source files

- `src/transport/peer.rs` — `PeerTransport`, `PeerTransportManager`, `TransportEvent`
- `src/transport/stun.rs` — STUN parser and response builder
- `src/forwarding/pipeline.rs` — `process_rtp_rtcp()`, `spawn_transport_event_handler()`
- `src/main.rs` — node-role UDP receive loop and event handler

---

## 2. Raft Commits → Subscription Engine

**Channel:** `broadcast::channel<RaftCommit>` (capacity: 64)
**Producer:** `RaftStateMachine::apply_entry()` — fires on every committed log entry
**Consumer:** `SubscriptionEngine::spawn_commit_listener()` — one `tokio::spawn` task

### Flow

```
Raft log committed
    └─ RaftStateMachine::apply_entry()
           └─ broadcast RaftCommit { command, term, index }
                  │
                  └─ SubscriptionEngine listener wakes
                         └─ recompute per-node SubscriptionTables
                         └─ push_tables() → SfuNodeClientPool::get_or_connect()
                                └─ gRPC SetSubscriptionTable (with retry/backoff)
```

### Why broadcast (not mpsc)?

Multiple consumers may need commit notifications in future (e.g., a metrics
collector, an audit log). `broadcast` allows N consumers without changing the
producer. The SE is currently the only consumer; new consumers add zero cost to
the producer.

### Source files

- `src/state/raft/` — `RaftStateMachine`, commit broadcast
- `src/control/subscription_engine/mod.rs` — `spawn_commit_listener()`
- `src/control/subscription_engine/push.rs` — `push_tables()`, `push_with_retry()`
- `src/rpc/sfu_node_client.rs` — `SfuNodeGrpcClient::set_subscription_table()`

---

## 3. Room Events → Signal Gateway

**Channel:** `broadcast::channel<RoomEvent>` (capacity: 256)
**Producer:** `RoomManager` — fires on every room lifecycle change
**Consumer:** Signal Gateway WebSocket session handlers (one per connected client)

### Events

| Event | When |
|---|---|
| `RoomCreated { room_id }` | New room placed on a node |
| `ParticipantJoined { room_id, peer_id, node_id }` | Peer joined, SDP negotiated |
| `ParticipantLeft { room_id, peer_id }` | Peer disconnected |
| `IceRestart { room_id, peer_id, target_node }` | Node failover — peer must renegotiate ICE |

### Why broadcast?

Each WebSocket session only cares about events for its own peer and room.
Using `broadcast` lets each session independently filter the stream without
requiring the Room Manager to maintain a per-session subscription list.

### Source files

- `src/control/room_manager/mod.rs` — `subscribe_events()`, event emission
- `src/gateway/session.rs` — WebSocket session event consumer

---

## 4. Node Deaths → Health Monitor → Room Manager

**Channel:** `broadcast::channel<NodeDeath>` (capacity: 32)
**Producer:** SWIM gossip layer — fires when a node transitions to Dead state
**Consumer:** `NodeHealthMonitor` task → calls `RoomManager::handle_node_failure()`

### Flow

```
SWIM failure detector: node N → Dead
    └─ broadcast NodeDeath { node_id }
           │
           └─ NodeHealthMonitor::wire_swim_deaths() listener
                  └─ RoomManager::handle_node_failure(node_id)
                         ├─ identify affected rooms
                         ├─ migrate participants to healthy nodes (3-phase)
                         └─ emit IceRestart events for each migrated peer
```

### Three-phase migration (async, non-blocking)

Each phase runs as a `tokio::spawn` task and emits events at completion,
ensuring the health monitor's main loop is never blocked by a slow gRPC call:

1. **Phase 1** — `InitIce` on target node → reserve SRTP session
2. **Phase 2** — update Raft state (atomic placement change)
3. **Phase 3** — `signal_ice_restart` to gateway → client renegotiates

### Source files

- `src/control/health/monitor.rs` — `NodeHealthMonitor`, `wire_swim_deaths()`
- `src/control/room_manager/migration.rs` — three-phase migration

---

## 5. Relay Stream Events → Audit Worker

**Channel:** `broadcast::channel<RelayStreamEvent>` (capacity: 64)
**Producer:** `RelayConnectionManager` — fires on QUIC stream lifecycle changes
**Consumer:** `RelayAuditWorker` (`spawn_relay_audit` in `control/workers.rs`)

### Events

| Event | Meaning |
|---|---|
| `StreamOpened { target_node, ssrc }` | Cross-node relay stream established |
| `StreamClosed { target_node, ssrc }` | SSRC relay stream torn down normally |
| `StreamFailure { target_node, ssrc }` | Stream lost unexpectedly |
| `ConnectionLost { target_node }` | Entire QUIC connection to a peer node lost |
| `ConnectionRestored { target_node }` | Reconnected after outage |

### Source files

- `src/relay/connection.rs` — `RelayConnectionManager`, event emission
- `src/control/workers.rs` — `spawn_relay_audit()`

---

## 6. Gossip GC Ticker

**Channel:** `tokio::time::interval` (period: configurable, default 30 s)
**Producer:** Tokio timer
**Consumer:** `spawn_gossip_gc()` in `control/workers.rs`

This bus is intentionally the simplest — a periodic ticker that drives
TTL-based expiry of stale gossip entries in `GossipCache`. No event payload
is needed: the action (scan and evict) is stateless.

### Source files

- `src/state/gossip/cache.rs` — `GossipCache::gc_expired()`
- `src/control/workers.rs` — `spawn_gossip_gc()`

---

## Synchronous Hot-Path Exceptions

Two paths bypass channels intentionally to keep median latency below 1 ms:

| Path | Why synchronous |
|---|---|
| **SRTP decrypt** (`srtp_pool.decrypt_rtp`) | Called inline in the UDP receive task. A channel hop here adds ~1–2 µs per packet and memory allocations. SRTP is lock-free (DashMap read) so it's safe to run inline. |
| **RTP routing** (`router.route`) | The `Arc<SubscriptionTableHandle>` is pointer-swapped (RCU); reading the table needs no lock. Running inline avoids a channel round-trip on every received packet. |
| **STUN response send** | Uses `tokio::spawn` for the send syscall but does not await it. The response bytes are small and the send is best-effort. |

All other cross-subsystem interactions use channels.

---

## Channel Reference Table

| Bus | Type | Capacity | Producer | Consumer(s) |
|---|---|---|---|---|
| `TransportEvent` | `mpsc` | 256 | `PeerTransport` (per peer) | Node event loop |
| `RaftCommit` | `broadcast` | 64 | `RaftStateMachine` | `SubscriptionEngine` |
| `RoomEvent` | `broadcast` | 256 | `RoomManager` | Signal Gateway sessions |
| `NodeDeath` | `broadcast` | 32 | SWIM gossip | `NodeHealthMonitor` |
| `RelayStreamEvent` | `broadcast` | 64 | `RelayConnectionManager` | `RelayAuditWorker` |
| Gossip GC ticker | `interval` | — | Tokio timer | `GossipCacheWorker` |

---

## Adding a New Event Bus

Follow this checklist when introducing a new event-driven boundary:

1. **Define the event enum** in the producing module with `#[derive(Debug, Clone)]`.
2. **Choose channel type:**
   - `mpsc` — single consumer, bounded backpressure needed (e.g., per-peer events).
   - `broadcast` — multiple consumers, or consumers may be added later without changing the producer.
3. **Create the channel** at startup (in `main.rs` or the component constructor) and pass `Sender` to the producer, `Receiver` to the consumer.
4. **Spawn the consumer task** with `tokio::spawn(async move { while let Some(ev) = rx.recv().await { ... } })`.
5. **Document the bus** in this file under a new numbered section.
6. **Never `await` across the bus boundary in the producer** — use `try_send` or `send` without awaiting in hot paths.
