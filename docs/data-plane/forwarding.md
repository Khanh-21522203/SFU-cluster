# SFU Cluster — RTP Forwarding Engine

> **Related:** [architecture.md](../architecture.md) · [components.md](../components.md)
> **Version:** 0.1 (Draft)

This document specifies the RTP forwarding engine — the data plane hot path. This is **fixed infrastructure** and is not a policy surface. Read this when implementing or reasoning about media forwarding correctness, latency, and resource limits.

---

## Table of Contents

1. [Responsibilities](#responsibilities)
2. [Packet Ingress Pipeline](#packet-ingress-pipeline)
3. [Subscription Table](#subscription-table)
4. [SSRC Rewriting](#ssrc-rewriting)
5. [Simulcast Layer Gating](#simulcast-layer-gating)
6. [NACK Buffer](#nack-buffer)
7. [PLI / FIR Generation](#pli--fir-generation)
8. [TWCC Feedback](#twcc-feedback)
9. [SRTP Session Management](#srtp-session-management)
10. [Jitter Buffer](#jitter-buffer)
11. [Packet Egress Pipeline](#packet-egress-pipeline)
12. [Resource Limits](#resource-limits)
13. [What Is Fixed](#what-is-fixed)

---

## Responsibilities

The RTP forwarding engine handles the entire media hot path on each SFU node. It performs these functions and no others:

| Function | Owned by | Notes |
|---|---|---|
| SRTP decrypt (publisher → SFU) | Forwarding engine | Per-session key from DTLS |
| SSRC demultiplex | Forwarding engine | Route to correct publisher context |
| Subscription Table lookup | Forwarding engine | Atomic read, no locks |
| Simulcast layer gate | Forwarding engine | Drop packets outside target layer |
| SSRC rewriting (SFU → subscriber) | Forwarding engine | Stable SSRC per subscriber |
| SRTP re-encrypt (SFU → subscriber) | Forwarding engine | Per-subscriber key from DTLS |
| NACK buffer management | Forwarding engine | Store + retransmit |
| TWCC packet timestamp recording | Forwarding engine | Input for CC feedback |
| PLI/FIR sending | RTCP Engine (triggered by forwarding engine) | On layer switch |
| Simulcast layer recommendation | Policy Executor (LayerHintPolicy) | Hint only; enforcement is here |

---

## Packet Ingress Pipeline

```mermaid
flowchart TB
    UDP["UDP socket recv()"] --> DEMUX["Packet Type Demux\n(DTLS handshake / STUN / RTP / RTCP)"]

    DEMUX -- STUN --> ICE["ICE Agent\n(connectivity checks, keepalives)"]
    DEMUX -- DTLS --> DTLS_SM["DTLS State Machine\n(handshake → keying material)"]
    DEMUX -- RTCP --> RTCP_IN["RTCP Ingress\n(NACK from subscriber → retransmit\nBWE feedback from subscriber)"]
    DEMUX -- RTP --> SRTP_D["SRTP Decrypt\n(ring/aws-lc-rs, AES-NI)"]

    SRTP_D --> SSRC_D["SSRC Demux\n→ publisher session context"]
    SSRC_D --> JITTER["Jitter Buffer\n(optional, configurable depth)"]
    JITTER --> ROUTER["RTP Router\n(hot path core)"]

    ROUTER --> ST["Subscription Table\natomic_load(Arc<SnapshotV_N>)"]
    ST --> EGRESS["Egress Loop\n(one iteration per EgressEntry)"]
```

Every step from `SRTP Decrypt` to `Egress Loop` runs in a single async task per publisher session. This keeps per-publisher state (SRTP context, jitter buffer, sequence state) on one core — no cross-core synchronization for the common case.

---

## Subscription Table

The Subscription Table is the **single writable interface between the control plane and the data plane**. The forwarding loop reads it without locks; the control plane writes new snapshots atomically.

### Data Structure

```rust
// Owned by the control-plane client task on the SFU node.
// Updated by swapping in a new Arc on every Subscription Engine push.
pub type SubscriptionTablePtr = Arc<SubscriptionTable>;

pub struct SubscriptionTable {
    pub version: u64,
    // Key: publisher SSRC as received on this node (before any rewriting)
    pub entries: HashMap<u32, Vec<EgressEntry>>,
}

pub struct EgressEntry {
    pub subscriber_id:    PeerId,
    pub transport_key:    TransportKey,   // index into SRTP session pool
    pub simulcast_config: LayerConfig,    // target spatial + temporal layers
    pub max_bitrate_kbps: u32,
    pub active:           bool,           // false = soft-pause (no teardown)
    pub ssrc_remap:       u32,            // the SSRC the subscriber should receive
}

pub struct LayerConfig {
    pub spatial:  u8,   // 0=low, 1=medium, 2=high
    pub temporal: u8,   // 0=lowest, 1=mid, 2=highest
}
```

### RCU Update Protocol

```mermaid
sequenceDiagram
    participant SE  as Subscription Engine (Control Plane)
    participant CLI as CP Client Task (on SFU node)
    participant ARC as Arc<SubscriptionTable> (atomic pointer)
    participant FWD as Forwarding Task (hot path)

    SE->>CLI: gRPC: SetSubscriptionTable(SnapshotV_N)
    CLI->>CLI: Deserialize → build new SubscriptionTable
    CLI->>ARC: Arc::swap(new_snapshot)
    Note over ARC: old Arc stays alive until\nlast forwarding task drops its clone
    CLI-->>SE: OK

    FWD->>ARC: atomic_load() → clone Arc (bump refcount, pure atomic)
    FWD->>FWD: Use snapshot for this packet batch
    FWD->>ARC: drop cloned Arc (decrement refcount)
    Note over ARC: if old snapshot refcount = 0, it is freed
```

**Invariant:** The forwarding task never holds the Arc across an `.await` point. It clones the Arc at the start of each packet batch, uses it for the batch, and drops it. This guarantees the old snapshot is freed promptly after a table update.

---

## SSRC Rewriting

Subscribers must receive a **stable SSRC** for each publisher track regardless of internal SSRC changes (e.g. when a publisher reconnects, or when the relay source node changes). The SSRC rewriter maps the internal SSRC to a subscriber-specific stable SSRC.

### Rewriting Rules

1. Each `(publisher_track_id, subscriber_id)` pair has an assigned stable `egress_ssrc` (stored in `EgressEntry.ssrc_remap`). This is assigned when the subscription is created and never changes as long as the subscription exists.
2. On egress, the SSRC field in the RTP header is overwritten with `egress_ssrc`.
3. The RTP sequence number continues monotonically per `egress_ssrc` — the rewriter tracks the last sent sequence number and adjusts for any gaps when the source changes (e.g. on relay path switch).

### Sequence Number Continuity on Source Switch

When the media source for a relay changes (e.g. relay path failover):

```
Before switch: SFU-A delivering SSRC=42 seq=1000..1050
After switch:  SFU-C delivering SSRC=42 seq=800..850  (different origin, different seq space)

Rewriter output (subscriber sees):
  SSRC=7001, seq=1051, 1052, 1053 ...  (continues from where A left off)
```

The rewriter maintains: `last_output_seq` per `egress_ssrc`. On source switch, it sets `seq_offset = last_output_seq + 1 - new_source_seq`.

A PLI is triggered on source switch to force a keyframe from the new source — the subscriber's decoder otherwise would not know a discontinuity occurred.

---

## Simulcast Layer Gating

For tracks with simulcast (VP8/VP9/AV1 simulcast or SVC), the publisher sends multiple simultaneous streams at different resolutions (spatial layers) and frame rates (temporal layers). The SFU gates which layer reaches each subscriber.

### Layer Identification

| Codec | Layer identification method |
|---|---|
| VP8 simulcast | RID header extension (RFC 8851) |
| VP9 SVC | Payload descriptor (SpatialLayerIndex, TemporalLayerIndex) |
| AV1 SVC | Dependency Descriptor extension (W3C) |
| H.264 simulcast | RID header extension |

The forwarding engine parses (or skips) the appropriate extension to determine the incoming packet's spatial and temporal layer index.

### Gating Logic

```rust
fn should_forward(packet: &RtpPacket, config: &LayerConfig) -> bool {
    let spatial  = packet.spatial_layer();   // parsed from extension
    let temporal = packet.temporal_layer();  // parsed from extension

    // Forward if packet's layer is at or below the configured max
    spatial  <= config.spatial &&
    temporal <= config.temporal
}
```

Packets with `spatial > config.spatial` are **dropped silently**. No NACK, no feedback — the publisher continues sending all layers; the SFU simply discards what is not needed.

### Layer Switching

When `LayerHintPolicy` recommends a higher or lower layer:

```mermaid
flowchart TB
    NewHint["New LayerConfig from Policy\n(e.g. spatial 1 → spatial 2)"] --> PLI_Check{"Switching to\nhigher layer?"}
    PLI_Check -- Yes --> PLI["Send PLI to publisher\n(request keyframe at new layer)"]
    PLI_Check -- No --> NoKey["No PLI needed\n(lower layer already has keyframes)"]
    PLI --> WaitKey["Wait for keyframe packet\nat new spatial layer"]
    WaitKey --> GateSwitch["Update LayerConfig\nin EgressEntry atomically"]
    NoKey --> GateSwitch
    GateSwitch --> Forward["Forward packets using new config"]
```

The gate switch itself is atomic — it is applied by the control plane task updating the `EgressEntry.simulcast_config` field in the new `SubscriptionTable` snapshot. It takes effect when the forwarding task next loads the snapshot (within microseconds).

---

## NACK Buffer

The NACK buffer holds recently-sent RTP packets per-publisher-session so they can be retransmitted to a subscriber that reports packet loss.

### Buffer Design

```
NackBuffer per publisher session {
    ring_buffer: RingBuffer<(seq: u16, packet: Bytes)>,
    capacity:    configurable (default: 200ms of packets at max bitrate)
}
```

A fixed-size ring buffer indexed by RTP sequence number. When the buffer is full, the oldest entry is evicted (low sequence numbers).

### Retransmission Flow

```mermaid
sequenceDiagram
    participant S   as Subscriber
    participant RE  as RTCP Engine
    participant NB  as NACK Buffer
    participant EG  as Egress (re-encrypt + send)

    S->>RE: RTCP NACK { ssrc=7001, lost=[seq=1023, 1027] }
    RE->>RE: Map egress SSRC=7001 → publisher SSRC=42
    RE->>RE: Map subscriber seq=1023,1027 → publisher seq=1023,1027\n(seq offset reversal)
    RE->>NB: Lookup seq=1023
    NB-->>RE: packet bytes (found)
    RE->>EG: Retransmit { subscriber, packet }
    EG->>S: SRTP-encrypted retransmit via UDP

    RE->>NB: Lookup seq=1027
    NB-->>RE: miss (evicted — too old)
    Note over RE: Ignore — packet too old to retransmit
```

---

## PLI / FIR Generation

The RTCP Engine generates PLI (Picture Loss Indication) and FIR (Full Intra Request) to request keyframes from publishers.

### When to Trigger

| Event | Message | Sent to |
|---|---|---|
| New subscriber joins and subscribes to a video track | PLI | Publisher |
| Simulcast layer switch (higher layer) | PLI | Publisher |
| Relay source switch (source node changed) | PLI | Publisher |
| Subscriber explicitly requests keyframe | FIR | Publisher |

PLI is the lightweight hint ("I need a keyframe"). FIR is the stronger command ("send a full intra-coded frame immediately"). FIR is used sparingly — it forces large keyframe packets that spike bitrate.

### Rate Limiting

PLI/FIR are rate-limited per `(publisher_ssrc)` to prevent a flood of keyframe requests degrading the publisher's bitrate:

| Limit | Default | Config |
|---|---|---|
| Minimum interval between PLI for same publisher | 500 ms | `forwarding.pli_interval_ms` |
| Minimum interval between FIR for same publisher | 2 s | `forwarding.fir_interval_ms` |

---

## TWCC Feedback

Transport-Wide Congestion Control (TWCC) feedback is essential for the publisher's sender-side bandwidth estimation (BBR/GCC). The forwarding engine records packet arrival timestamps and sends them back to the publisher as RTCP TWCC feedback.

### Recording

Every incoming RTP packet that carries the `transport-wide-cc-02` (or `-01`) header extension is timestamped at arrival (monotonic clock, nanosecond precision). The transport sequence number from the extension is stored alongside the timestamp.

### Sending

The RTCP Engine aggregates up to 100 ms of arrival records and sends a single RTCP TWCC feedback packet to the publisher. This is the primary signal for the publisher's GCC/BBR controller.

```
RTCP TWCC packet contains:
  - base sequence number
  - packet status chunks (received / not received)
  - per-packet receive delta (µs resolution)
```

---

## SRTP Session Management

Each peer has one SRTP context for inbound (publisher decrypt) and one for outbound (subscriber encrypt). Contexts are created at DTLS handshake completion and destroyed at peer departure.

### Session Pool

```rust
pub struct SrtpSessionPool {
    // Indexed by TransportKey (matches EgressEntry.transport_key)
    sessions: HashMap<TransportKey, SrtpSession>,
}

pub struct SrtpSession {
    pub encrypt_ctx: SrtpContext,   // for sending to this subscriber
    pub decrypt_ctx: SrtpContext,   // for receiving from this publisher
    pub peer_id:     PeerId,
    pub created_at:  Instant,
}
```

Session keys are derived from DTLS keying material (`ExtractedKeys`) using the standard RFC 5764 DTLS-SRTP procedure. The forwarding engine holds an `Arc<SrtpSessionPool>` that is updated by the DTLS task when a new key is established.

### Key Rotation

RFC 5764 does not mandate in-session key rotation. For long sessions (> 2^31 packets on the same key), the SRTP context must be re-keyed. This triggers a new DTLS handshake (ICE restart). The platform does not support in-band re-keying without an ICE restart.

---

## Jitter Buffer

An optional jitter buffer can be inserted between SRTP decrypt and the RTP Router. It absorbs burst packet reordering from the network before the packet enters the forwarding path.

### When to Enable

| Scenario | Recommendation |
|---|---|
| LAN / data center peers | Disable (low jitter expected; adds latency) |
| Internet peers | Enable with 20–40 ms depth |
| Mobile peers | Enable with 40–80 ms depth |

The jitter buffer is configured per-room or per-participant via `RoomConfig.jitter_buffer_ms`. If depth = 0, the buffer is bypassed entirely (zero added latency).

### Reordering Handling

The jitter buffer holds packets for up to `depth_ms` and releases them in sequence-number order. Packets arriving out of order within the depth window are reordered. Packets arriving after the window has advanced (too late) are dropped (treated as lost — subscriber will NACK).

---

## Packet Egress Pipeline

```mermaid
flowchart TB
    ENTRY["EgressEntry\n(from Subscription Table)"] --> ACTIVE_CHECK{"active == true?"}
    ACTIVE_CHECK -- No --> DROP["Drop packet\n(soft-pause — no teardown)"]
    ACTIVE_CHECK -- Yes --> LAYER_GATE["Simulcast Layer Gate\n(check spatial + temporal layer)"]
    LAYER_GATE -- Layer mismatch --> DROP
    LAYER_GATE -- Layer match --> SSRC_RW["SSRC Rewriter\n(overwrite RTP SSRC field + seq adjustment)"]
    SSRC_RW --> SRTP_E["SRTP Re-encrypt\nusing subscriber's SRTPSession"]
    SRTP_E --> NACK_STORE["NACK Buffer Store\n(store encrypted packet for retransmit)"]
    NACK_STORE --> TWCC_STAMP["TWCC Send Timestamp\n(record send time for subscriber CC)"]
    TWCC_STAMP --> UDP["UDP sendmsg()\nto subscriber's ICE-negotiated address"]
```

---

## Resource Limits

| Resource | Default | Config Key |
|---|---|---|
| Max SRTP sessions per node | 2,000 | `forwarding.max_srtp_sessions` |
| NACK buffer depth (per publisher) | 200 ms | `forwarding.nack_buffer_ms` |
| NACK ring buffer max entries | 2,048 packets | `forwarding.nack_buffer_packets` |
| Max SSRC remapping entries | 10,000 | `forwarding.max_ssrc_remap_entries` |
| Jitter buffer depth | 0 ms (disabled) | `forwarding.jitter_buffer_ms` |
| Max simulcast layers per track | 3 spatial × 3 temporal | Fixed by codec |
| PLI rate limit | 500 ms / publisher | `forwarding.pli_interval_ms` |
| FIR rate limit | 2,000 ms / publisher | `forwarding.fir_interval_ms` |
| TWCC feedback interval | 100 ms | `forwarding.twcc_feedback_interval_ms` |
| Max UDP packet size (recv) | 1,500 bytes (Ethernet MTU) | Fixed |

SFU node capacity at full load (16-core, AES-NI enabled):

| Metric | Estimate |
|---|---|
| Concurrent SRTP sessions | ~2,000 |
| RTP packets per second | ~200,000 pps |
| Total egress bandwidth | ~1–2 Gbps |
| Active rooms | ~200 (10 participants each) |

These are rough estimates — actual limits depend on packet size distribution, simulcast fan-out ratio, and NACK retransmit rate.

---

## What Is Fixed

The following are **not configurable and not policy surfaces**. They are platform invariants:

| Fixed behavior | Invariant |
|---|---|
| SRTP algorithm negotiation | Chosen during DTLS handshake; the SFU accepts what the client offers per RFC 5764 |
| SSRC rewriting | Always performed on egress; never exposed to policy |
| Layer gate enforcement | Data plane always enforces the layer config; policy hint cannot override network-driven downgrade |
| NACK retransmission | Always enabled; depth is configurable but the mechanism is fixed |
| TWCC feedback | Always sent at configured interval for all publisher sessions |
| Sequence number continuity | Always maintained on SSRC remap; never skipped |
| PLI/FIR rate limiting | Always enforced; not overridable per-subscriber |
| Max relay depth (2 hops) | Enforced in relay graph construction; policy cannot exceed this |
