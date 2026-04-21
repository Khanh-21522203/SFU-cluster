# SFU DTLS/ICE Transport — Implementation Walkthrough

## Summary

Complete WebRTC transport layer (ICE + DTLS + SRTP key derivation) with full
pipeline integration and cross-node relay routing. All 100 tests pass.

---

## Commits

| SHA | Title |
|-----|-------|
| `44cc868` | `feat: WebRTC transport (ICE/DTLS) + cross-node relay routing` |
| `bb8b622` | `feat: wire ICE/DTLS transport into forwarding pipeline` |
| `9f460c3` | `docs: add DTLS transport implementation walkthrough` |

---

## Changes

### `src/transport/` (new module)

#### `mod.rs`
Re-exports `PeerTransportManager`, `PeerTransportConfig`, `TransportEvent`.

#### `stun.rs`
- Manual RFC 5389 STUN Binding Request parser + response builder
- `XOR-MAPPED-ADDRESS` for both IPv4 and IPv6
- `MESSAGE-INTEGRITY` HMAC-SHA1 over local ICE password
- 5 unit tests

#### `conn.rs` — `UdpChannelConn`
- Implements `webrtc_util::Conn` over in-memory mpsc channels
- Allows the `dtls` crate to run over a virtual socket (no real OS socket)
- Ingress: external → DTLS engine via `ingress_tx`
- Egress: DTLS engine → external via `egress_rx`
- 2 unit tests

#### `peer.rs` — `PeerTransportManager` + `PeerTransport`

State machine per peer: `Connecting → DtlsHandshaking → Established / Failed`

| Method | What it does |
|--------|--------------|
| `register(key, config)` | Start tracking a new peer session |
| `handle_stun(key, data, src, sender)` | Parse STUN, respond, transition → `DtlsHandshaking` |
| `handle_dtls(key, data)` | Feed raw bytes to DTLS engine via channel |
| `spawn_dtls_task()` | Spawns async DTLS handshake using `dtls 0.17.1` |

**SRTP key derivation** (RFC 5705):
- Extracts `master_secret`, `local_random`, `remote_random` from `key_log_data()`
- Derives 60 bytes via `P_SHA256(master_secret, "EXTRACTOR-dtls_srtp" ‖ client_random ‖ server_random, 60)`
- Format: `client_key(16) ‖ server_key(16) ‖ client_salt(14) ‖ server_salt(14)`

**Events emitted:**

| Event | Payload | Consumer action |
|-------|---------|-----------------|
| `PeerAddrResolved` | `transport_key`, `peer_addr` | `table.update_peer_addr()` |
| `DtlsEstablished` | `transport_key`, `key_material[60]` | `srtp_pool.register_session()` |
| `TransportFailed`  | `transport_key`, `reason` | log + session teardown |

7 unit tests (register/unregister, STUN noop, STUN state transition, P_SHA256 length + determinism, key material length + client≠server).

---

### `src/control/subscription_engine/plan.rs` — `TODO(relay)` resolved

`aggregate_to_tables()` now detects cross-node subscriptions:

```
if pub_node != sub_node:
    publisher's node table: EgressEntry { relay_node: Some(sub_node) }   ← relay hop
    subscriber's node table: EgressEntry { relay_node: None }             ← local UDP
else:
    subscriber's node table: EgressEntry { relay_node: None }             ← same node
```

Borrow-checker fix: removed long-lived `ssrc_map` binding; uses inline
`node_tables.entry(sub_node.clone()).or_default()` per branch.

---

### `src/forwarding/subscription_table.rs`

Added `SubscriptionTableHandle::update_peer_addr(transport_key, peer_addr)`:
- Loads current snapshot, clones + updates `peer_addr` on all matching `EgressEntry` rows
- Atomically swaps in new snapshot (lock-free via `ArcSwap`)
- Only swaps if at least one entry was updated

---

### `src/forwarding/pipeline.rs`

| Change | Detail |
|--------|--------|
| `run_ingress` channel type | `Receiver<Bytes>` → `Receiver<(Bytes, SocketAddr)>` |
| `PacketKind::Stun` | `mgr.lock().await.handle_stun(key, data, src_addr, udp_sender)` |
| `PacketKind::Dtls` | `mgr.lock().await.handle_dtls(key, data)` |
| `set_transport_manager(mgr)` | Wraps in `Arc<Mutex<>>`, stored as `transport_mgr` field |
| `spawn_transport_event_handler(event_rx)` | Tokio task: routes transport events to table + srtp_pool |
| 4 test call sites | Updated to send `(datagram, dummy_addr)` tuples |

---

## Test Results

```
running 100 tests
test result: ok. 100 passed; 0 failed; 0 ignored
```

---

## Production Wiring Checklist

To bring the transport layer fully online in `main.rs` / the UDP ingress task:

```rust
// 1. Create pipeline + transport manager
let mut pipeline = ForwardingPipeline::with_config(table, ...);
let (mut mgr, event_rx) = PeerTransportManager::new(local_addr, 256);

// 2. Register a session per peer (called from signaling)
mgr.register(TransportKey(peer_id), PeerTransportConfig { .. });

// 3. Attach manager + start event handler
pipeline.set_transport_manager(mgr);
pipeline.spawn_transport_event_handler(event_rx);

// 4. UDP socket loop feeds (bytes, src_addr) into run_ingress channels
//    pipeline.run_ingress(transport_key, rx).await;
```
