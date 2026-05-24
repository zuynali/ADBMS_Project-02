#!/usr/bin/env bash
# Phase 3 benchmark driver — starts cluster, runs benchmark, saves results.
set -e

COORD_PORT=6001
SHARD1_PORT=7001
SHARD2_PORT=7002
SHARD3_PORT=7003

SHARD_BIN="./bin/shardkv"
COORD_BIN="./bin/shardkv-coord"
BENCH_BIN="./bin/benchmark"

LOG_DIR="chaos/logs"
RESULT_FILE="$LOG_DIR/benchmark_latest.log"

if [ ! -f "$BENCH_BIN" ]; then
    echo "Run 'make' first."
    exit 1
fi

PIDS=()
cleanup() {
    for pid in "${PIDS[@]}"; do kill -9 "$pid" 2>/dev/null || true; done
    PIDS=()
    rm -rf bench_d1 bench_d2 bench_d3 bench_coord
}
trap cleanup EXIT

mkdir -p "$LOG_DIR"

start_shard() {
    local id=$1 port=$2
    mkdir -p "./bench_d$id"
    $SHARD_BIN --shard "$id" --port "$port" --data "./bench_d$id" >/dev/null 2>&1 &
    PIDS+=($!)
}

echo "=== Phase 3 Benchmark ==="
cleanup
start_shard 1 $SHARD1_PORT
start_shard 2 $SHARD2_PORT
start_shard 3 $SHARD3_PORT
mkdir -p bench_coord
$COORD_BIN --port $COORD_PORT \
    --shards "1@localhost:$SHARD1_PORT,2@localhost:$SHARD2_PORT,3@localhost:$SHARD3_PORT" \
    --data ./bench_coord >/dev/null 2>&1 &
PIDS+=($!)
sleep 2

echo "[*] Running benchmark (this may take a few minutes)..."
"$BENCH_BIN" 2>&1 | tee "$RESULT_FILE"
echo ""
echo "[PASS] Benchmark complete. Results: $RESULT_FILE"
echo "Copy throughput numbers into DESIGN.md section 8."
