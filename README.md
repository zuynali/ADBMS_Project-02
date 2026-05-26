# Sharded KV Store with Two-Phase Commit

**Advanced Database Management — CS 4th Semester | Project 02**  
Language: C++17 and C++15

---

## Overview

A distributed key-value store partitioned across three shard servers, with a coordinator that routes client requests using **consistent hashing** (FNV-1a, 150 virtual nodes per shard). Multi-key transactions spanning multiple shards use **two-phase commit (2PC)** to guarantee atomicity.

---

## Project Structure

```
It may slightly vary
.
├── src/
│   ├── ring.hpp       # Consistent hash ring (header-only)
│   ├── proto.hpp      # Binary wire protocol (header-only)
│   ├── wal.hpp / wal.cpp
│   ├── shard.cpp      # Shard server
│   ├── coord.cpp      # Coordinator (2PC)
│   └── cli.cpp        # Client REPL
├── tests/
│   ├── ring_test.cpp
│   ├── proto_test.cpp
│   ├── wal_replay_test.cpp
│   ├── txn_test.sh      # Phase 2 correctness (integration)
│   └── benchmark.cpp    # Phase 3 throughput
├── chaos/
│   ├── chaos_test.sh    # Phase 3 failure scenarios
│   └── logs/            # output from `make chaos`
├── docker-compose.yml
├── DESIGN.md            # convert to design.pdf for submission
└── Makefile
```

---

## Build

```bash
make              # all binaries in bin/
make test         # ring + proto + WAL unit tests
make txn-test     # Phase 2: 100 two-shard txns, 3-shard, forced abort
make chaos        # Phase 3: scenarios 1–6 (logs → chaos/logs/)
make benchmark    # prints usage; run bin/benchmark with cluster up
make benchmark-run # auto-start cluster + benchmark → chaos/logs/benchmark_latest.log
make phase3       # chaos + benchmark-run (full Phase 3)
make clean
```

| Binary | Role |
|--------|------|
| `bin/shardkv` | Shard server |
| `bin/shardkv-coord` | Coordinator |
| `bin/shardkv-cli` | Client REPL |
| `bin/ring_test` | Ring unit tests |
| `bin/proto_test` | Framing unit tests |
| `bin/wal_replay_test` | WAL replay unit tests |
| `bin/benchmark` | Throughput benchmark |

---

## Run cluster (development)

```bash
# Terminal 1–3
./bin/shardkv --shard 1 --port 7001 --data ./d1
./bin/shardkv --shard 2 --port 7002 --data ./d2
./bin/shardkv --shard 3 --port 7003 --data ./d3

# Terminal 4
./bin/shardkv-coord --port 6001 \
  --shards 1@localhost:7001,2@localhost:7002,3@localhost:7003 \
  --data ./coord_data

# Terminal 5
./bin/shardkv-cli localhost 6001
```

### Docker Compose

```bash
docker compose up --build
./bin/shardkv-cli localhost 6001
```

Simulate shard failure: `docker compose stop shard1`

---

## Client commands

| Command | Description |
|---------|-------------|
| `PUT key value` | Single-key write, or stage inside `BEGIN` |
| `GET key` | Read |
| `DELETE key` | Delete |
| `BEGIN` | Start transaction (`tx_id` returned) |
| `COMMIT` | Run 2PC (verbose phase output) |
| `ABORT` | Discard transaction |
| `FAIL` | Abort current txn (simulates failed PREPARE) |
| `\keys` | Keys seen by coordinator |
| `\stats` | Cluster stats + txn counters |
| `QUIT` | Disconnect |

### Example 2PC session

```
> BEGIN
txn started (tx_id=1)

> PUT alice 90
staged on shard 2

> PUT bob 60
staged on shard 1

> COMMIT
PREPARE: sent to shards [1, 2]
PREPARE: shard 1 -> YES
PREPARE: shard 2 -> YES
DECISION: COMMIT
COMMIT: sent to shards [1, 2]
COMMIT: shard 1 -> ACK
COMMIT: shard 2 -> ACK
OK (tx_id=1 committed, 2 keys across 2 shards)
```

---

## Chaos / testing env vars

| Variable | Effect |
|----------|--------|
| `CHAOS_CRASH_ON_PREPARE` | Shard exits when PREPARE received |
| `CHAOS_CRASH_AFTER_PREPARE` | Shard exits after voting YES |
| `CHAOS_IGNORE_PREPARE` | Shard drops PREPARE (partition) |
| `CHAOS_SLOW_PREPARE` | Shard sleeps 2s on PREPARE |
| `CHAOS_CRASH_BEFORE_DECISION` | Coordinator exits before WAL decision |
| `CHAOS_CRASH_AFTER_DECISION` | Coordinator exits after WAL decision |
| `SHARD_FORCE_NO_PREPARE=1` | Shard votes NO on PREPARE |

---

## Architecture notes

- **Ring:** FNV-1a, 150 vnodes/shard, O(log N) lookup.
- **2PC:** Coordinator logs decision before sending `COMMIT`/`ABORT` to shards.
- **WAL:** CRC32 + `fsync` on every append (shard and coordinator).
- **Coordinator:** one thread per client; per-shard locks on shard TCP connections.

---

## Submission checklist

- [ ] `make test` && `make txn-test`
- [ ] `make phase3` (or `make chaos` && `make benchmark-run`)
- [ ] Copy benchmark numbers into `DESIGN.md` §8
- [ ] `pandoc DESIGN.md -o design.pdf`
- [ ] Zip includes `chaos/logs/chaos_latest.log` and `benchmark_latest.log`
