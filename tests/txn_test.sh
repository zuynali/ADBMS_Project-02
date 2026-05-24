#!/usr/bin/env bash
# Phase 2 correctness test (manual § Phase 2 — Correctness Testing)
set -e

COORD_PORT=6010
SHARD1_PORT=7011
SHARD2_PORT=7012
SHARD3_PORT=7013

SHARD_BIN="./bin/shardkv"
COORD_BIN="./bin/shardkv-coord"
CLI_BIN="./bin/shardkv-cli"

if [ ! -f "$SHARD_BIN" ]; then
    echo "Run 'make' first."
    exit 1
fi

PIDS=()
cleanup() {
    for pid in "${PIDS[@]}"; do kill -9 "$pid" 2>/dev/null || true; done
    PIDS=()
    rm -rf txn_d1 txn_d2 txn_d3 txn_coord
}
trap cleanup EXIT

shard_of_put() {
    echo -e "PUT $1 1\nQUIT" | $CLI_BIN localhost $COORD_PORT 2>/dev/null | head -1 \
        | sed -n 's/.*shard \([0-9]*\)).*/\1/p'
}

start_shard() {
    local id=$1 port=$2
    shift 2
    mkdir -p "./txn_d$id"
    env "$@" $SHARD_BIN --shard "$id" --port "$port" --data "./txn_d$id" >/dev/null 2>&1 &
    PIDS+=($!)
}

start_coord() {
    mkdir -p txn_coord
    $COORD_BIN --port $COORD_PORT \
        --shards "1@localhost:$SHARD1_PORT,2@localhost:$SHARD2_PORT,3@localhost:$SHARD3_PORT" \
        --data ./txn_coord >/dev/null 2>&1 &
    PIDS+=($!)
    sleep 1.5
}

run_client() {
    echo -e "$1" | $CLI_BIN localhost $COORD_PORT
}

echo "=== Phase 2: 2PC correctness ==="
cleanup
start_shard 1 $SHARD1_PORT
start_shard 2 $SHARD2_PORT
start_shard 3 $SHARD3_PORT
start_coord

K1="" K2="" S1="" S2=""
for i in $(seq 0 9999); do
    k="txpair_$i"
    s=$(shard_of_put "$k")
    if [ -z "$S1" ]; then K1=$k; S1=$s
    elif [ "$s" != "$S1" ] && [ -z "$S2" ]; then K2=$k; S2=$s; break
    fi
done

if [ -z "$K2" ]; then
    echo "[FAIL] could not find two keys on different shards"
    exit 1
fi
echo "[*] Cross-shard keys: $K1 (shard $S1), $K2 (shard $S2)"

echo "[*] 100 two-shard commits..."
for n in $(seq 1 100); do
    run_client "BEGIN\nPUT ${K1}_${n} v${n}\nPUT ${K2}_${n} v${n}\nCOMMIT\nQUIT" >/dev/null
    v1=$(run_client "GET ${K1}_${n}\nQUIT" | head -1)
    v2=$(run_client "GET ${K2}_${n}\nQUIT" | head -1)
    echo "$v1" | grep -q "v${n}" || { echo "[FAIL] ${K1}_${n}"; exit 1; }
    echo "$v2" | grep -q "v${n}" || { echo "[FAIL] ${K2}_${n}"; exit 1; }
done
echo "[PASS] 100 two-shard transactions"

A="" B="" C=""
for i in $(seq 0 9999); do
    k="tx3_$i"
    s=$(shard_of_put "$k")
    [ "$s" = "1" ] && [ -z "$A" ] && A=$k
    [ "$s" = "2" ] && [ -z "$B" ] && B=$k
    [ "$s" = "3" ] && [ -z "$C" ] && C=$k
    [ -n "$A" ] && [ -n "$B" ] && [ -n "$C" ] && break
done

if [ -z "$A" ] || [ -z "$B" ] || [ -z "$C" ]; then
    echo "[FAIL] could not find keys on all three shards"
    exit 1
fi
echo "[*] Three-shard keys: $A, $B, $C"
for n in $(seq 1 20); do
    run_client "BEGIN\nPUT ${A}_${n} x\nPUT ${B}_${n} x\nPUT ${C}_${n} x\nCOMMIT\nQUIT" >/dev/null
done
echo "[PASS] 20 three-shard transactions"

echo "[*] Forced abort (SHARD_FORCE_NO_PREPARE)..."
cleanup
start_shard 1 $SHARD1_PORT
start_shard 2 $SHARD2_PORT SHARD_FORCE_NO_PREPARE=1
start_shard 3 $SHARD3_PORT
start_coord

OUT=$(run_client "BEGIN\nPUT abort_a 1\nPUT abort_b 2\nCOMMIT\nQUIT")
echo "$OUT"
echo "$OUT" | grep -qi "aborted" || { echo "[FAIL] expected abort"; exit 1; }
v=$(run_client "GET abort_a\nQUIT" | head -1)
echo "$v" | grep -q "ERR" || { echo "[FAIL] abort_a visible after abort"; exit 1; }
echo "[PASS] forced PREPARE NO abort"

echo ""
echo "=== All Phase 2 correctness tests passed ==="
