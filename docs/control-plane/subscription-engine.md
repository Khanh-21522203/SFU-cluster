# SFU Cluster — Subscription Engine

> **Related:** [architecture.md](../architecture.md) · [room-manager.md](./room-manager.md) · [data-plane/forwarding.md](../data-plane/forwarding.md)
> **Version:** 0.1 (Draft)

This document specifies the Subscription Engine: how subscription plans are computed, how they are applied to SFU nodes, how relay streams are managed as a function of subscriptions, and how plan versioning prevents races.

---

## Table of Contents

1. [Responsibilities](#responsibilities)
2. [Subscription Plan Model](#subscription-plan-model)
3. [Triggers](#triggers)
4. [Computation Flow](#computation-flow)
5. [Eager vs. Lazy Subscription](#eager-vs-lazy-subscription)
6. [Plan Application](#plan-application)
7. [Relay Stream Management](#relay-stream-management)
8. [Plan Versioning and Races](#plan-versioning-and-races)
9. [Active Speaker Subscription Pattern](#active-speaker-subscription-pattern)
10. [Failure Handling](#failure-handling)

---

## Responsibilities

The Subscription Engine owns:
- Computing `SubscriptionPlan` per participant by calling `SubscriptionPolicy`
- Diffing the new plan against the current plan to find changes
- Pushing `SubscriptionTable` snapshots to the relevant SFU nodes
- Opening and closing inter-node relay streams based on plan changes
- Version-stamping plans to detect and resolve concurrent updates

The Subscription Engine does **not** own:
- The algorithm for which tracks to subscribe to → `SubscriptionPolicy` (Policy Executor)
- ICE/DTLS session setup → SFU node (ICE agent)
- Relay protocol mechanics → Relay Manager on each SFU node

---

## Subscription Plan Model

### SubscriptionPlan (per participant)

A `SubscriptionPlan` is the complete set of tracks a subscriber should receive and at what configuration. It is computed fresh whenever topology changes.

```
SubscriptionPlan {
    subscriber_id: PeerId,
    version:       u64,        // monotonically increasing per subscriber
    entries:       Map<TrackId, SubConfig>,
}

SubConfig {
    publisher_id:       PeerId,
    publisher_node:     NodeId,
    ssrc:               u32,           // publisher SSRC on their node
    active:             bool,          // false = soft-pause (no relay teardown yet)
    max_layer:          LayerConfig,   // from LayerHintPolicy
    priority:           u8,            // higher = forwarded first when BW limited
}
```

### SubscriptionTable (data plane view, per SFU node)

The Subscription Engine translates `SubscriptionPlan` into the `SubscriptionTable` format that the forwarding engine reads:

```
SubscriptionTable {
    version: u64,
    entries: Map<SSRC, Vec<EgressEntry>>,
    // Key: publisher SSRC as it arrives on THIS node
    //   - if publisher is local: their actual SSRC
    //   - if publisher is remote: the relay-incoming SSRC (same value passthrough)
    // Value: list of local subscribers that should receive this SSRC
}
```

One `SubscriptionTable` exists per SFU node. Each SFU node's table contains only:
- Publishers local to that node → direct entries
- Remote publishers whose relay streams terminate on that node → relay-ingress entries

Publishers on a third node that do not have any subscribers on this node are **not present** in the table.

---

## Triggers

The Subscription Engine re-evaluates subscription plans whenever the room topology changes:

```mermaid
flowchart TB
    T1["ParticipantJoined\n(new subscriber or publisher)"] --> RECOMPUTE
    T2["ParticipantLeft\n(publisher leaves — all subscribers lose their track)"] --> RECOMPUTE
    T3["TrackAdded\n(publisher adds a new track mid-call)"] --> RECOMPUTE
    T4["TrackRemoved\n(publisher mutes or stops a track)"] --> RECOMPUTE
    T5["ManualSubscriptionChange\n(client-driven: unsubscribe from a track)"] --> RECOMPUTE
    T6["ParticipantMigrated\n(subscriber moved to a different node)"] --> RECOMPUTE
    T7["LayerHintChanged\n(BWE feedback triggers policy hint update)"] --> PARTIAL["Partial update:\nUpdate LayerConfig only\nNo relay changes needed"]
    RECOMPUTE["Full plan recompute\nfor affected subscribers"]
```

**Batching:** Events arriving within a 5 ms window are batched into a single recompute. This prevents cascading recomputes during rapid join sequences (e.g. 10 participants joining a room in quick succession).

### Trigger Source: Raft Commit Events

All topology-changing triggers (T1–T6) originate from **Raft commit events**, not from gossip polls. When the Raft state machine applies a log entry (e.g. `PlaceParticipant`, `EvictParticipant`), it pushes the resulting `RoomTopology` object directly to the Subscription Engine in-process alongside the trigger type.

Consequences:
- The SE **never reads gossip** to obtain the room topology for subscription computation
- The topology the SE receives is always the exact committed state — zero propagation delay, zero staleness
- If Raft is unavailable (leader election in progress), no commits occur → no triggers fire → the SE is idle, which is correct because no topology changes are being committed during that window

---

## Computation Flow

```mermaid
flowchart TB
    TRIGGER["Trigger event(s) received"] --> BATCH["Batch window: 5ms\ncollect concurrent events"]
    BATCH --> FETCH_TOPO["Use RoomTopology v_N\npushed by Raft state machine\n(in-process, zero propagation delay)"]
    FETCH_TOPO --> AFFECTED["Determine affected subscribers:\n• All subscribers (if publisher left/joined)\n• One subscriber (if manual change)\n• All subscribers of migrated peer's publishers"]
    AFFECTED --> LOOP_START["For each affected subscriber:"]
    LOOP_START --> FETCH_LAYER["Call LayerHintPolicy per publisher track\n(50ms deadline)"]
    FETCH_LAYER --> CALL_POLICY["Call SubscriptionPolicy(\nsubscriber, publishers, room_config)\n(50ms deadline)"]
    CALL_POLICY --> BUILD_PLAN["Build SubscriptionPlan v_N"]
    BUILD_PLAN --> DIFF["Diff vs current plan v_{N-1}:\n+ added entries\n- removed entries\n~ changed entries (layer / active)"]
    DIFF --> APPLY["Apply to SFU node(s):\n→ push new SubscriptionTable snapshot\n→ open/close relay streams"]
    APPLY --> UPDATE_VERSION["Store plan v_N as current"]
    UPDATE_VERSION --> GOSSIP["Update subscription/version/{node_id}\nin gossip hot tier"]
    GOSSIP --> LOOP_START
```

### Computing the SubscriptionTable from Plans

After computing plans for all affected subscribers, the Subscription Engine aggregates them into a per-node `SubscriptionTable`:

```mermaid
flowchart LR
    PLANS["SubscriptionPlan\nfor S1, S2, S3\n(all on Node B)"] --> AGGREGATE["Group by publisher SSRC:\nFor SSRC=42 (from Node A via relay):\n  → S1 EgressEntry {active, layer:high}\n  → S2 EgressEntry {active, layer:low}\nFor SSRC=101 (local to Node B):\n  → S3 EgressEntry {active, layer:med}"]
    AGGREGATE --> TABLE["SubscriptionTable v_N\n(for Node B)"]
    TABLE --> PUSH["Push to Node B's\ncontrol-plane client task\nvia gRPC"]
```

---

## Eager vs. Lazy Subscription

### Eager Subscription

Every subscriber automatically subscribes to every publisher's tracks as soon as they join.

```
SubscriptionPolicy (eager) for subscriber S:
  return all publisher tracks in room as active entries
```

| Pro | Con |
|---|---|
| Instant track availability | O(N²) subscription entries for N participants |
| No subscription latency | 100 participants × 99 publishers = 9,900 table entries per node |
| Simple to implement and reason about | Relay bandwidth = bitrate × (N-1) per publisher regardless of actual interest |

**Use when:** Room size ≤ threshold (default: 8 participants). The default `SubscriptionPolicy` implementation switches automatically based on room size.

### Lazy (Policy-driven) Subscription

Subscriptions are computed by `SubscriptionPolicy` and applied on-demand. A participant only receives tracks they explicitly need.

```
SubscriptionPolicy (lazy/active-speaker) for subscriber S:
  active_speakers = room.last_n_speakers(n=4)
  return tracks from active_speakers only, plus all audio tracks
```

| Pro | Con |
|---|---|
| Scales to hundreds of participants | 50–200 ms delay from trigger to media flowing |
| Relay bandwidth proportional to actual viewing interest | More complex policy logic to get right |
| Table size bounded by subscription count, not participant count | Client must handle subscription updates (UI for which streams are visible) |

**Use when:** Room size > threshold, or product has explicit subscription semantics (webinar, classroom).

### Subscription Latency Budget

The delay from a trigger event to media flowing for a new subscription:

| Step | Time |
|---|---|
| Trigger received + batch window | 5 ms |
| Topology fetch (gossip hot tier) | < 1 ms |
| Policy Executor call | ≤ 50 ms |
| SubscriptionTable diff + build | < 1 ms |
| gRPC push to SFU node | < 5 ms |
| RCU swap on SFU node | < 1 ms |
| Relay stream establish (if needed) | 5–20 ms (QUIC stream open) |
| PLI + keyframe from publisher | 50–150 ms (one keyframe interval) |
| **Total: subscriber sees video** | **~100–200 ms** |

---

## Plan Application

### Pushing to SFU Nodes

New subscription plans are pushed to SFU nodes via a gRPC unary call:

```protobuf
service SfuNodeControl {
    rpc SetSubscriptionTable(SetSubscriptionTableRequest) returns (SetSubscriptionTableResponse);
}

message SetSubscriptionTableRequest {
    string             node_id   = 1;
    SubscriptionTable  table     = 2;
    uint64             version   = 3;
}

message SetSubscriptionTableResponse {
    uint64 applied_version = 1;  // version now active on node
    bool   was_stale       = 2;  // true if node already had a newer version (race)
}
```

The SFU node's control-plane client task receives the new table, builds an `Arc<SubscriptionTable>`, and swaps the atomic pointer. The old Arc is freed when the last forwarding task drops its reference.

### Partial Updates (Layer Config Only)

When only the `LayerConfig` changes (e.g. subscriber's BWE changed and `LayerHintPolicy` returned a new recommendation), a full table rebuild is not needed. The Subscription Engine sends a targeted update:

```protobuf
service SfuNodeControl {
    rpc UpdateLayerConfig(UpdateLayerConfigRequest) returns (google.protobuf.Empty);
}

message UpdateLayerConfigRequest {
    string node_id        = 1;
    string subscriber_id  = 2;
    string track_id       = 3;
    LayerConfig new_layer = 4;
}
```

The SFU node applies this by building a new `SubscriptionTable` with only the changed entry updated and swapping in the new snapshot. This avoids deserializing and re-sending the full table (which can be large for big rooms).

---

## Relay Stream Management

The Subscription Engine is the **sole orchestrator** of inter-SFU relay streams. No component opens or closes relay streams directly except via the Subscription Engine.

### Relay Demand Computation

After computing all subscription plans, the Subscription Engine builds a relay demand matrix:

```
RelayDemand = {
    (publisher_node, subscriber_node): Set<SSRC>
    // For each (source, destination) node pair, the set of SSRCs
    // that must be relayed because at least one subscriber on destination
    // is subscribed to a publisher on source
}
```

This is computed from the full set of subscription plans across all subscribers in the room.

### Opening Relay Streams

```mermaid
sequenceDiagram
    participant SE  as Subscription Engine
    participant NA  as SFU Node A (publisher side)
    participant NB  as SFU Node B (subscriber side)

    SE->>SE: RelayDemand: (A, B, SSRC=42) added
    SE->>NA: OpenRelayStream(target=B, ssrc=42)
    NA->>NB: QUIC stream OPEN_BI for SSRC=42
    NB-->>NA: Stream accepted
    NA-->>SE: OK (stream_id=7)
    Note over NA, NB: RTP packets for SSRC=42\nNow flow A → B
```

### Closing Relay Streams

```mermaid
sequenceDiagram
    participant SE  as Subscription Engine
    participant NA  as SFU Node A (publisher side)

    SE->>SE: RelayDemand: (A, B, SSRC=42) removed\n(last subscriber on B unsubscribed)
    SE->>NA: CloseRelayStream(target=B, ssrc=42)
    Note over NA: Send RELAY_FIN flag on stream
    NA->>NA: Drain 500ms
    NA->>NA: Close QUIC stream
    NA-->>SE: OK
```

**Drain window:** 500 ms after sending RELAY_FIN before hard-closing the stream. This allows in-flight packets to be delivered before the stream disappears.

### Relay Diff Algorithm

```
current_relay = existing relay demand matrix
new_relay     = computed from new subscription plans

to_open  = new_relay - current_relay   // new (node_pair, ssrc) entries
to_close = current_relay - new_relay   // removed (node_pair, ssrc) entries

for each (publisher_node, ssrc) in to_open:
    call publisher_node.OpenRelayStream(target=subscriber_node, ssrc=ssrc)

for each (publisher_node, ssrc) in to_close:
    call publisher_node.CloseRelayStream(target=subscriber_node, ssrc=ssrc)
```

### Relay Stream Renewal (Heartbeat)

Relay streams require periodic **renewal** from the Subscription Engine to prevent orphaned streams from persisting after close command failures or SE restarts.

The SFU node's Relay Manager enforces a renewal deadline per active stream. If no renewal arrives within the deadline, the node closes the stream **autonomously** without waiting for an explicit `CloseRelayStream` command.

| Timer | Value | Config Key |
|---|---|---|
| Renewal interval (SE → SFU) | 10 s | `relay.renewal_interval_secs` |
| Auto-close deadline (SFU-side) | 20 s (2 × renewal interval) | Derived |

```mermaid
sequenceDiagram
    participant SE  as Subscription Engine
    participant NA  as SFU Node A (publisher side)

    loop Every 10s
        SE->>NA: RenewRelayStreams(active_ssrcs=[42, 101] for NodeB)
        NA->>NA: Reset auto-close timer for each SSRC
        NA-->>SE: OK
    end

    Note over NA: No renewal received for SSRC=42 within 20s
    NA->>NA: Auto-close relay stream (SSRC=42 → Node B)
    Note over NA: Sends RELAY_FIN · releases stream state
```

This self-cleaning mechanism handles cases where:
- A `CloseRelayStream` command was lost in transit
- The SE restarted and lost its in-memory relay demand matrix without cleanly issuing close commands
- A diff algorithm bug caused a stream to be absent from the demand matrix without a close command being issued

The existing 60 s GC audit (full relay graph vs. current subscription plans) remains as a secondary safety net to catch bugs in the renewal tracking itself.

---

## Plan Versioning and Races

### Why Races Occur

Multiple events can trigger subscription recomputes concurrently:
- Two participants join at the same time
- A participant joins while another is migrating

### Version Ordering

Each subscriber has a monotonically increasing plan version. When a new plan is computed:

```mermaid
sequenceDiagram
    participant SE  as Subscription Engine Instance A
    participant SE2 as Subscription Engine Instance B (concurrent)
    participant SN  as SFU Node

    SE->>SN: SetSubscriptionTable(subscriber=S1, version=5, table=T_A)
    SE2->>SN: SetSubscriptionTable(subscriber=S1, version=6, table=T_B)

    Note over SN: Receives both; applies higher version only
    SN->>SN: Apply T_B (v=6) — discard T_A (v=5, stale)
    SN-->>SE: was_stale=true (v=5 was not applied)
    SN-->>SE2: was_stale=false (v=6 was applied)
```

**Rule:** SFU nodes accept a new `SubscriptionTable` only if its version is **strictly greater** than the currently active version. Lower-version pushes return `was_stale=true` and are ignored.

### Version Source

Plan versions are derived from the `RoomTopology.version` (Raft-assigned, monotonically increasing per room) combined with a per-subscriber sequence number:

```
plan_version = room_topology_version × 10000 + subscriber_sequence
```

This ensures that any plan computed from a newer topology always has a higher version than any plan from an older topology, regardless of which control plane instance computed it.

---

## Active Speaker Subscription Pattern

One of the most common `SubscriptionPolicy` implementations for medium-large rooms. Subscribers receive only the N most recently active speakers (those who have published audio above a threshold recently).

### Active Speaker Detection

Active speaker state is maintained by the SFU node's RTCP Engine:

```mermaid
sequenceDiagram
    participant PUB as Publisher (P1)
    participant RTCP as RTCP Engine (on SFU Node)
    participant SE  as Subscription Engine

    loop Every 200ms
        RTCP->>RTCP: Measure RTP audio level extension (RFC 6464)\non incoming packets from P1
        alt Audio level > threshold (e.g. -30 dBov)
            RTCP->>RTCP: Update active_speaker_state[P1].last_active = now
        end
    end

    loop Every 500ms
        RTCP->>SE: ActiveSpeakersUpdate(room_id, ranked_speakers=[P1, P3, P2, ...])
    end
```

The Subscription Engine receives `ActiveSpeakersUpdate` as a trigger event. It calls `SubscriptionPolicy` which uses `room.participants[*].is_last_n_speaker` (pre-computed from the update) to decide subscriptions.

### Active Speaker Hysteresis

To prevent rapid subscription churn (subscribing/unsubscribing every few seconds as speakers change):

| Rule | Value |
|---|---|
| Add new speaker to subscription | Immediately when they enter top-N |
| Remove old speaker from subscription | Only after 2 s of silence (hysteresis) |
| Maximum subscription changes per peer per second | 1 (rate-limited in Subscription Engine) |

---

## Failure Handling

### Policy Executor Timeout

If `SubscriptionPolicy` times out (> 50 ms):

1. Use the last computed plan for this subscriber as-is (no change)
2. Log a policy timeout metric
3. Schedule a retry after 200 ms (backoff)

Existing media continues uninterrupted — the subscriber keeps receiving whatever they were receiving before the timeout.

### SFU Node Unreachable

If pushing a `SubscriptionTable` to an SFU node fails (gRPC error):

```mermaid
flowchart TB
    FAIL["SetSubscriptionTable gRPC failed\n(SFU node unreachable)"] --> RETRY["Retry with exponential backoff:\n100ms, 200ms, 400ms, 800ms, 1600ms"]
    RETRY --> SUCCESS{"Succeeded?"}
    SUCCESS -- Yes --> DONE["Apply confirmed"]
    SUCCESS -- No --> NHM_CHECK{"Is node declared\nDead by NHM?"}
    NHM_CHECK -- Yes --> ABANDON["Abandon push:\nNode failure recovery\nwill handle this"]
    NHM_CHECK -- No --> ALERT["Alert: node unreachable but\nnot declared Dead\nContinue retrying + escalate to operator"]
```

### Inconsistent Relay State

If a relay stream open/close command fails (relay stream could not be established):

| Failure | Response |
|---|---|
| `OpenRelayStream` fails | Retry 3 times; if still failing, mark relay edge as `Degraded`; call `CascadeRoutingPolicy` for alternate path |
| `CloseRelayStream` fails | Mark stream as `PendingClose`; background worker retries every 5 s for up to 60 s |
| Relay stream reports `Failed` state | Subscription Engine notified via gRPC stream event; triggers relay recompute |

### Stale Relay Streams (Safety GC)

A background worker on the Subscription Engine runs every 60 s and audits the active relay graph against the current subscription plans. Any relay stream that cannot be justified by the current plans (orphaned) is immediately closed. This is a safety net for bugs in the diff algorithm — it prevents wasted bandwidth from accumulating silently.
