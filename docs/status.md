# SFU Cluster — Implementation Status
_Last updated: 2026-04-23_

## Legend

| Symbol | Meaning |
|--------|---------|
| ✅ | Complete — production-quality implementation |
| 🟡 | Mostly Complete — works end-to-end, specific gaps remain |
| 🟠 | Partial — skeleton exists but major feature missing |
| 🔴 | Stub — file/structure exists, no real logic |

---

## 1. Proto / Build Layer

| File | Status | Notes |
|------|--------|-------|
| `proto/raft.proto` | ✅ | Full `RaftService` contract |
| `proto/sfu_node.proto` | ✅ | Full `SfuNodeControl` contract |
| `proto/policy.proto` | ✅ | All 6 RPCs + shared context types (`PolicyService`) |
| `proto/signaling.proto` | ✅ | `GatewayControl` service — 5 internal RPCs |
| `proto/admin.proto` | ✅ | `AdminService` — 7 operator RPCs |
| `build.rs` | ✅ | All 5 protos compiled unconditionally |

---

## 2. Data Plane — Forwarding Engine (`src/forwarding/`)

| File | Status | Notes |
|------|--------|-------|
| `pipeline.rs` | ✅ | Full UDP pipeline: STUN/DTLS/SRTP/RTP dispatch, extmap, packet classification |
| `router.rs` | ✅ | `RtpRouter` with subscription table lookup, SSRC rewrite, NACK, relay hook structure |
| `srtp.rs` | 🟡 | `SrtpSessionPool` + AES-CM-128-HMAC-SHA1-80. Gap: no integration test for decrypt path |
| `subscription_table.rs` | ✅ | Lock-free `SubscriptionTableHandle`, egress entries, per-peer SSRCs |
| `ssrc_rewriter.rs` | ✅ | `SsrcRewriterMap`, per-peer SSRC offset rewriting |
| `nack_buffer.rs` | ✅ | `NackBufferMap`, sliding-window RTX store |
| `rtcp.rs` | ✅ | `RtcpEngine`: PLI, FIR, NACK generation, RR/SR parsing |
| `rtp_ext.rs` | ✅ | RTP header extension parser (one-byte/two-byte, all standard extensions) |
| `jitter_buffer.rs` | ✅ | Jitter buffer with reorder window |
| `simulcast_gate.rs` | 🟡 | Layer switching gate. Gap: no bandwidth-estimation (BWE) integration |
| **Relay hook in pipeline** | 🔴 | `// TODO(relay)` in `pipeline.rs` — `try_relay()` is implemented but never called from the hot path |

---

## 3. Transport Layer — ICE/DTLS (`src/transport/`)

| File | Status | Notes |
|------|--------|-------|
| `peer.rs` | ✅ | Full ICE/DTLS state machine (Connecting → DtlsHandshaking → Established → Failed), STUN Binding Response, RFC 5705 P_SHA256 key derivation. Unit-tested. |
| `stun.rs` | ✅ | STUN Binding Request parse + response builder, HMAC-SHA1 `MESSAGE-INTEGRITY` |
| `conn.rs` | ✅ | `UdpChannelConn` bridging async UDP ↔ `dtls` crate |

---

## 4. Inter-SFU Relay (`src/relay/`)

| File | Status | Notes |
|------|--------|-------|
| `connection.rs` | ✅ | QUIC `RelayConnectionManager`: lazy connect, exponential backoff (100 ms → 5 s), accept loop, egress/ingress dispatch. Unit-tested. |
| `stream.rs` | ✅ | Egress/ingress stream tasks, `RELAY_FIN` framing, auto-close deadline |
| `tls.rs` | ✅ | mTLS cluster cert generation, rustls + quinn server/client config builders |
| `framing.rs` | ✅ | `RelayWirePacket` binary framing (4 B SSRC ‖ 2 B peer_id ‖ 1 B flags ‖ payload) |
| `health.rs` | 🟡 | RTT snapshot from QUIC stats. Gap: not wired to `NodeHealthMonitor`; no threshold alerts |
| `backpressure.rs` | ✅ | Backpressure byte counter |

---

## 5. Signaling Gateway (`src/gateway/`)

| File | Status | Notes |
|------|--------|-------|
| `mod.rs` | ✅ | `GatewayRuntimeConfig` + `spawn()` entry point — all dependencies wired |
| `auth.rs` | ✅ | JWT validation (HMAC-SHA256), dev-bypass mode |
| `rate_limiter.rs` | ✅ | Token-bucket rate limiter per client IP |
| `notify.rs` | ✅ | `NotifyDispatcher` + `SessionRegistry` — Room Manager event → WebSocket push |
| `session.rs` | 🟡 | Session state machine (Connecting → Active → Leaving). Join/leave/ICE flows coded. Gap: offer/answer SDP passthrough partially stubbed |
| `websocket.rs` | 🟡 | `WsGatewayServer` listener. Gap: `tokio_tungstenite` upgrade and message framing partially complete |
| `grpc.rs` | 🔴 | **Documented stub only** — `GatewayControl` tonic server not implemented (P2 item) |

---

## 6. Control Plane — Room Manager (`src/control/room_manager/`)

| File | Status | Notes |
|------|--------|-------|
| `mod.rs` | ✅ | Full `RoomManagerApi` impl: `create_room`, `destroy_room`, `participant_join` (5-step flow), `participant_leave`, `handle_node_failed`, `handle_rebalancing_needed` |
| `placement.rs` | ✅ | `build_placement_context`, `validate_placement`, `select_fallback_node`, `validate_room_capacity` |
| `topology.rs` | ✅ | `TopologyTracker`: in-memory `RoomTopology` store, `rooms_on_node`, `all_rooms` |
| `lifecycle.rs` | ✅ | `validate_room_id`, room config defaults |
| `migration.rs` | 🟡 | `MigrationCoordinator` 4-phase protocol. Phases 1–2 (prepare + InitIce) done. Gap: phase 3 (signal ICE restart to client) needs `GatewayControl` gRPC; phase 4 (old session teardown) not yet called |
| `cascade.rs` | 🟡 | `CascadeGraphBuilder` calls `CascadeRoutingPolicy`. Gap: relay stream open/close not invoked from here |

---

## 7. Control Plane — Subscription Engine (`src/control/subscription_engine/`)

| File | Status | Notes |
|------|--------|-------|
| `mod.rs` | ✅ | Full `recompute_subscriptions`, diff, gRPC `UpdateSubscription` push |
| `plan.rs` | ✅ | `SubscriptionPlan` builder — calls `SubscriptionPolicy` |
| `diff.rs` | ✅ | Subscription diff: added/removed/changed entries |
| `relay_demand.rs` | ✅ | Cross-node relay demand calculator |
| `versioning.rs` | ✅ | Version tracking and staleness detection |
| `push.rs` | 🟡 | Diff push via `SfuNodeClient::update_subscription`. Gap: no retry on transient gRPC error |

---

## 8. Control Plane — Health & Failure (`src/control/health/`)

| File | Status | Notes |
|------|--------|-------|
| `monitor.rs` | 🟡 | `NodeHealthMonitor`: consumes SWIM death events, calls `handle_node_failed`. Gap: capacity threshold polling not started; `handle_rebalancing_needed` not triggered automatically |
| `failure.rs` | 🟡 | `FailureHandler`: declares node dead in Raft, initiates migration. Gap: `BulkSignalICERestart` to gateway not wired (`gateway/grpc.rs` stub) |
| `rebalancing.rs` | 🟠 | `RebalancingEvaluator` structure and policy call wired. Gap: no periodic ticker; never fires automatically |

---

## 9. State Layer — Raft (`src/state/raft/`)

| File | Status | Notes |
|------|--------|-------|
| `store.rs` | ✅ | `SfuStateMachine` + `RaftStateMachineStore`: applies all Raft commands |
| `log_store.rs` | ✅ | `SfuLogStore`: openraft-compatible append-only log |
| `client.rs` | ✅ | `SfuRaftClient`: `write_command`, `is_leader`, linearizable read |
| `commands.rs` | ✅ | All `RaftCommand` variants: CreateRoom, DestroyRoom, PlaceParticipant, EvictParticipant, UpdateNodeCapacity |
| `network.rs` | ✅ | `SfuRaftNetwork`: openraft `RaftNetwork` impl using gRPC |

---

## 10. State Layer — Gossip / SWIM (`src/state/gossip/`)

| File | Status | Notes |
|------|--------|-------|
| `swim.rs` | ✅ | Full SWIM daemon: probe cycle, indirect probe (k=3), suspicion reaper (5 s), anti-entropy Push (10 s), piggybacked gossip. Probe keyed by ID (collision-free). |
| `cache.rs` | 🟡 | `GossipCache`: TTL eviction, version-gated upsert. Gap: `// TODO` — still uses `serde_json`; `proto::NodeCapacity` / `proto::RoomTopology` encode not wired |
| `entry.rs` | ✅ | `GossipEntry` with wire-TTL conversion |

---

## 11. gRPC Layer (`src/rpc/`)

| File | Status | Notes |
|------|--------|-------|
| `raft_codec.rs` | ✅ | Full `From`/`TryFrom` between openraft and proto types |
| `raft_server.rs` | ✅ | tonic `RaftService` server |
| `sfu_node_server.rs` | ✅ | tonic `SfuNodeControl` server: InitIce, UpdateSubscription, TeardownPeer, BulkInitIce |
| `sfu_node_client.rs` | 🟡 | gRPC client impl. Gap: no retry on transient errors |
| `sfu_node_pool.rs` | ✅ | Lazy-connect per-`NodeId` gRPC connection pool |

---

## 12. Policy Framework (`src/policy/`)

| File | Status | Notes |
|------|--------|-------|
| `traits.rs` | ✅ | All 6 policy trait definitions |
| `defaults.rs` | ✅ | Full default implementations for all 6 traits (real algorithms) |
| `context.rs` | ✅ | `PolicyContext` builder |
| `client.rs` | 🟠 | Structure and per-call methods exist. **Critical gap**: no tonic gRPC channel — all calls silently fall to built-in defaults. `LastGoodCache` and audit logging not implemented. |

---

## 13. Policy Executor Binary (`src/bin/policy_executor.rs`)

| Status | Notes |
|--------|-------|
| 🔴 Stub | CLI parsing + tracing init only. `PolicyServiceServer` not constructed. tonic gRPC server not started. |

---

## 14. Admin API (`src/admin/`)

| File | Status | Notes |
|------|--------|-------|
| `routes.rs` | 🔴 | Comments only — no axum routes |
| `grpc.rs` | 🔴 | Comments only — `AdminService` tonic server not implemented |
| `mod.rs` | 🔴 | Module skeleton only |

---

## 15. Observability (`src/metrics/`)

| Status | Notes |
|--------|-------|
| 🟡 | `ForwardingMetrics` struct with atomic counters exists. Gap: not exported as Prometheus `/metrics` endpoint (admin routes are stubs) |

---

## 16. Config (`src/config/`)

| Status | Notes |
|--------|-------|
| ✅ | All TOML sections defined: `GatewayConfig`, `RaftConfig`, `RelayConfig`, `RateLimitConfig`, `PolicyConfig` |

---

## 17. Domain Types (`src/types/`)

| Status | Notes |
|--------|-------|
| ✅ | All domain types defined: `NodeId`, `PeerId`, `RoomId`, `TrackId`, `TransportKey`, `RoomConfig`, `PolicyContext`, `RoomState`, `ParticipantInfo`, `ClusterSnapshot`, `NodeCapacity`, `RoomEvent`, `SfuError`, etc. |

---

## Priority Gaps

| # | Gap | Severity | Blocked by |
|---|-----|----------|-----------|
| 1 | Relay pipeline hook (`pipeline.rs` TODO) | 🔴 Critical | Nothing — pure wiring |
| 2 | `PolicyClient` gRPC channel | 🔴 Critical | Nothing — proto ready |
| 3 | Policy Executor gRPC server | 🔴 Critical | Nothing — proto ready |
| 4 | `GatewayControl` gRPC server (`gateway/grpc.rs`) | 🔴 Critical | Nothing — proto ready |
| 5 | Rebalancing periodic ticker | 🟠 High | Nothing — `RebalancingEvaluator` exists |
| 6 | Migration phase 4 (old session teardown) | 🟠 High | Nothing — `TeardownPeer` RPC exists |
| 7 | Migration phase 3 (signal ICE restart) | 🟠 High | Gap #4 (GatewayControl) |
| 8 | Admin REST routes (axum) | 🟠 High | Nothing — state store + room manager ready |
| 9 | Admin gRPC server | 🟠 High | Nothing — proto ready |
| 10 | Prometheus `/metrics` endpoint | 🟡 Medium | Nothing — counters exist |
| 11 | Gossip proto serialization (`cache.rs`) | 🟡 Medium | Nothing — `policy.proto` defines `NodeCapacity` |
| 12 | Relay health alerting → `NodeHealthMonitor` | 🟡 Medium | Nothing — both sides exist |
| 13 | Subscription push retry | 🟡 Medium | Nothing — pure error handling |
| 14 | Simulcast gate BWE integration | 🟡 Medium | Nothing — TWCC/REMB parsing in `rtp_ext.rs` |

---

## Unblocked Work Items

Every gap in the table above is **unblocked** except Gap #7 (migration phase 3), which requires Gap #4 first. All others can be started immediately in any order.

### Suggested work order (by impact):
1. **Gap #1** — Relay pipeline hook → enables cross-node media forwarding
2. **Gap #2 + #3** — PolicyClient channel + Policy Executor server → enables custom policies
3. **Gap #4** — GatewayControl gRPC → unblocks failure recovery signal path
4. **Gap #7** — Migration phase 3 (depends on #4)
5. **Gap #5** — Rebalancing ticker → enables automatic load management
6. **Gap #6** — Migration phase 4 cleanup
7. **Gap #8 + #9** — Admin API → enables operational management
8. **Gap #10** — Prometheus endpoint → observability
9. **Gaps #11–14** — Quality improvements (gossip proto, retry, relay health, BWE)
