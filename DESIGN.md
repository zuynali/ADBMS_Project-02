# Design Document — Sharded KV Store with 2PC

**Export for submission:** `pandoc DESIGN.md -o design.pdf` (max 12 pages).

---

## 1. Consistent hash ring

- **Hash:** FNV-1a 32-bit (`ring.hpp`).
- **Virtual nodes:** 150 per shard → 450 positions for 3 shards.
- **Lookup:** sorted ring + `lower_bound`, wrap to index 0.
- **Tests:** `make test` — distribution 28–38% per shard; ~1/3 keys move when adding a shard.

---

## 2. Wire protocols

**Client → coordinator (text):** `PUT`, `GET`, `DELETE`, `BEGIN`, `COMMIT`, `ABORT`, `FAIL`, `\keys`, `\stats`, `QUIT`.

**Coordinator → shard (binary):** 12-byte header (`msg_len`, `msg_type`, `flags`, `tx_id`) + body. Types in `proto.hpp`.

---

## 3. Shard

- **Store:** committed `unordered_map`.
- **Staging:** `g_staged[tx_id]`.
- **WAL:** `SINGLE_*`, `TXN_PREPARE`, `TXN_COMMIT`, `TXN_ABORT` with CRC32 + `fsync`.

**Replay:** PREPARE without COMMIT/ABORT → in-doubt staging; PREPARE+COMMIT → apply; PREPARE+ABORT → discard.

---

## 4. Coordinator

- **Ring + shard TCP connections** (reconnect on failure).
- **Txn table:** `g_txns[tx_id]` with ops and shard set.
- **WAL:** `TX_BEGIN`, `TX_COMMIT_DECISION`, `TX_ABORT_DECISION`, `TX_DONE`.
- **Concurrency:** one thread per client; per-shard mutex on coordinator→shard messages (Phase 3 scenario 6).

**Critical:** coordinator **fsync's decision before** sending `COMMIT`/`ABORT` to shards.

---

## 5. 2PC sequence (multi-shard)

```
Client          Coordinator              Shards
  | BEGIN  -->  alloc tx_id
  | PUT    -->  STAGE ----------------->  stage op
  | COMMIT -->  PREPARE -------------->  WAL PREPARE, vote YES/NO
              log COMMIT/ABORT decision (fsync)
              COMMIT/ABORT ------------>  apply or discard, ACK
  |<-- OK ----
```

Single-shard `BEGIN`…`COMMIT` skips PREPARE and sends `COMMIT_TXN` directly.

---

## 6. Crash recovery

| Event | Recovery |
|-------|----------|
| Shard: PREPARE, no decision yet | In-doubt until coordinator sends COMMIT/ABORT |
| Coord: decision, no TX_DONE | Resend COMMIT/ABORT on restart |
| Coord: TX_BEGIN only | Broadcast ABORT to all shards |

---

## 7. Chaos scenarios (observed behavior)

Run: `make chaos` → log at `chaos/logs/chaos_latest.log`.

### Scenario 1 — Shard crash during PREPARE

Shard 2 sets `CHAOS_CRASH_ON_PREPARE=1`. Coordinator sends PREPARE; shard 2 dies before voting. Coordinator times out or sees failure → **ABORT**. After shard 2 restarts, `GET` shows keys were never committed. **Invariant: no partial commit.**

### Scenario 2 — Shard crash after PREPARE, before COMMIT

Shard 2 votes YES then exits (`CHAOS_CRASH_AFTER_PREPARE`). Coordinator logs **COMMIT decision** and commits shard 1. Coordinator restart replays WAL and **resends COMMIT** to shard 2. Shard 2 WAL replay leaves in-doubt state until COMMIT arrives. **Invariant: transaction eventually completes.**

### Scenario 3 — Coordinator crash before decision (blocking)

All shards vote YES; coordinator exits (`CHAOS_CRASH_BEFORE_DECISION`) **before** writing decision. Shards hold in-doubt locks on staged keys. Unrelated single-key ops still work. On coordinator restart, recovery finds `TX_BEGIN` without decision → **broadcast ABORT**. This demonstrates 2PC **blocking** if the coordinator dies after PREPARE but before a durable decision and never returns.

### Scenario 4 — Coordinator crash after COMMIT decision

Coordinator writes `TX_COMMIT_DECISION` then exits (`CHAOS_CRASH_AFTER_DECISION`) before sending COMMIT. Restart replays decision and **resends COMMIT**; all keys visible after recovery.

### Scenario 5 — Partition (shard ignores PREPARE)

Shard 3 ignores PREPARE (`CHAOS_IGNORE_PREPARE`). Three-shard transaction times out on shard 3 → coordinator **ABORTs** all participants; no keys committed.

### Scenario 6 — Concurrent single-key during 2PC

Shard 2 uses `CHAOS_SLOW_PREPARE` (2s sleep). Second client issues `PUT`/`GET` on unrelated key `c` while first client is in PREPARE. With per-client coordinator threads and per-shard locks, **unrelated keys remain available**; 2PC does not freeze the whole cluster.

---

## 8. Benchmark results

Run: `make benchmark-run` → `chaos/logs/benchmark_latest.log`.

| Workload | Count | Throughput (fill in after run) |
|----------|-------|------------------------------|
| Single-key PUT | 10,000 | ______ puts/sec |
| 2-shard 2PC txn | 1,000 | ______ txns/sec |
| Single-shard multi-key txn | 1,000 | ______ txns/sec |

**Analysis (template):** 2PC is slower than single-key PUT because each commit needs PREPARE + decision + COMMIT round-trips to multiple shards. Single-shard multi-key should be fastest among txn types (no PREPARE phase).

---

## 9. Known limitations

- Coordinator is multi-client but not replicated (SPOF).
- `\keys` tracks coordinator-routed writes only.
- No TLS; fixed 3-shard cluster.
- No dynamic shard addition (bonus).
