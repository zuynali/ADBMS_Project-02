# Design Document — Sharded KV Store with 2PC

Convert this file to `design.pdf` for submission (e.g. `pandoc DESIGN.md -o design.pdf`).

## 1. Consistent hash ring

- **Hash:** FNV-1a 32-bit (`ring.hpp`).
- **Virtual nodes:** 150 per physical shard (`Hashring::DEFAULT_VNODES`).
- **Lookup:** `lower_bound` on sorted ring; wrap to first vnode if key hash exceeds all positions.
- **Tests:** `make test` runs distribution (28–38% per shard) and resize movement (~1/3 keys move when adding a shard).

## 2. Wire protocols

### Client → coordinator (text)

`PUT`, `GET`, `DELETE`, `BEGIN`, `COMMIT`, `ABORT`, `FAIL`, `\keys`, `\stats`, `QUIT`.

### Coordinator → shard (binary)

12-byte header: `msg_len`, `msg_type`, `flags`, `tx_id`, then body. See `proto.hpp`.

## 3. Shard data structures & WAL

- **Store:** `unordered_map<string,string>` committed data.
- **Staging:** `g_staged[tx_id]` → list of `StagedOp`.
- **WAL types:** `SINGLE_PUT`, `SINGLE_DEL`, `TXN_PREPARE`, `TXN_COMMIT`, `TXN_ABORT` (CRC32 + fsync per append).

**Recovery:** Replay singles; PREPARE without COMMIT/ABORT → in-doubt staging; PREPARE+COMMIT → apply; PREPARE+ABORT → discard.

## 4. Coordinator transaction table & WAL

- **Table:** `g_txns[tx_id]` with ops and involved shard set.
- **Coordinator WAL:** `TX_BEGIN`, `TX_COMMIT_DECISION`, `TX_ABORT_DECISION`, `TX_DONE`.
- **Critical rule:** Decision record is **fsync'd before** `COMMIT`/`ABORT` messages are sent to shards.

## 5. 2PC commit sequence

1. **Staging:** `STAGE` per op (not durable on coordinator).
2. **Prepare:** `PREPARE` to all shards; shards write `TXN_PREPARE` and vote YES/NO.
3. **Decision:** Coordinator logs commit or abort decision.
4. **Finish:** `COMMIT_TXN` or `ABORT_TXN` to all participants; collect ACKs.

Single-shard transactions skip PREPARE and send `COMMIT_TXN` directly.

## 6. Crash recovery

| Side | Behavior |
|------|----------|
| Shard | In-doubt PREPARE → wait for coordinator decision |
| Coordinator | Resend decision if `TX_*_DECISION` without `TX_DONE` |
| Coordinator | `TX_BEGIN` only → broadcast `ABORT` to all shards |

## 7. Chaos scenarios (`make chaos`)

| # | Scenario | Expected |
|---|----------|----------|
| 1 | Shard crash on PREPARE | Coordinator aborts; no leaked keys |
| 2 | Shard crash after PREPARE | Decision COMMIT on disk; recovery completes |
| 3 | Coordinator crash before decision | Shards in-doubt; restart coord aborts txns |
| 4 | Coordinator crash after decision | Recovery resends COMMIT |
| 5 | Shard ignores PREPARE | Timeout → abort |
| 6 | Concurrent single-key during 2PC | Unrelated keys still writable |

**Blocking (scenario 3):** If the coordinator dies after all shards voted YES but **before** writing the decision, shards remain in-doubt until the coordinator returns — classic 2PC blocking.

## 8. Benchmark (`./bin/benchmark`)

Run with cluster up on port 6001. Record:

- Single-key PUTs / sec (10,000 ops)
- Two-shard 2PC txns / sec (1,000 txns)
- Single-shard multi-key txns / sec (1,000 txns)

_Paste your measured numbers here before submitting._

## 9. Known limitations

- Single-threaded coordinator (one client at a time).
- `\keys` only tracks coordinator-routed writes.
- No TLS / authentication.
- Fixed three-shard cluster.
