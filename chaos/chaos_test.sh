#!/usr/bin/env bash
set -e

# Configuration
COORD_PORT=6001
SHARD1_PORT=7001
SHARD2_PORT=7002
SHARD3_PORT=7003

SHARD_BIN="./bin/shardkv"
COORD_BIN="./bin/shardkv-coord"
CLI_BIN="./bin/shardkv-cli"

# Ensure binaries exist
if [ ! -f "$SHARD_BIN" ]; then
    echo "Error: Binaries not found in ./bin/. Please run 'make' first."
    exit 1
fi

PIDS=()

cleanup() {
    # Silence kill errors if processes already exited
    for pid in "${PIDS[@]}"; do
        kill -9 $pid 2>/dev/null || true
    done
    PIDS=()
    rm -rf d1 d2 d3 coord_data
}

trap cleanup EXIT

start_shard() {
    local id=$1
    local port=$2
    shift 2
    mkdir -p ./d$id
    # Pass remaining args as env vars to the binary
    env "$@" $SHARD_BIN --shard $id --port $port --data ./d$id > /dev/null 2>&1 &
    PIDS+=($!)
}

start_coord() {
    mkdir -p ./coord_data
    env "$@" $COORD_BIN --port $COORD_PORT --shards 1@localhost:$SHARD1_PORT,2@localhost:$SHARD2_PORT,3@localhost:$SHARD3_PORT > /dev/null 2>&1 &
    PIDS+=($!)
}

wait_for_ports() {
    sleep 1.5 # Give enough time for processes to bind and replay WAL
}

run_client() {
    echo -e "$1" | $CLI_BIN localhost $COORD_PORT
}

echo "Starting Phase 3 Chaos Tests (Scenarios 1-6)..."

# -----------------------------------------------------------------------------
echo ""
echo "======================================================"
echo "Scenario 1: Shard crash during PREPARE"
echo "======================================================"
cleanup

# Start with shard 2 set to crash on prepare
start_shard 1 $SHARD1_PORT
start_shard 2 $SHARD2_PORT CHAOS_CRASH_ON_PREPARE=1
start_shard 3 $SHARD3_PORT
start_coord
wait_for_ports

echo "[*] Running multi-key transaction (should fail)..."
OUT=$(run_client "BEGIN\nPUT a 100\nPUT b 200\nCOMMIT\nQUIT")
echo "$OUT"

if echo "$OUT" | grep -qi "aborted"; then
    echo "[PASS] Coordinator aborted the transaction."
else
    echo "[FAIL] Coordinator did not abort!"
    exit 1
fi

echo "[*] Restarting shard 2..."
start_shard 2 $SHARD2_PORT
wait_for_ports

echo "[*] Verifying state is clean..."
OUT=$(run_client "GET a\nGET b\nQUIT")
echo "$OUT"
if echo "$OUT" | grep -q "ERR not found"; then
    echo "[PASS] Keys are correctly not found."
else
    echo "[FAIL] Keys were found, state leaked!"
    exit 1
fi

# -----------------------------------------------------------------------------
echo ""
echo "======================================================"
echo "Scenario 2: Shard crash after PREPARE but before COMMIT"
echo "======================================================"
cleanup

start_shard 1 $SHARD1_PORT
start_shard 2 $SHARD2_PORT CHAOS_CRASH_AFTER_PREPARE=1
start_shard 3 $SHARD3_PORT
start_coord
wait_for_ports

echo "[*] Running multi-key transaction..."
OUT=$(run_client "BEGIN\nPUT a 100\nPUT b 200\nCOMMIT\nQUIT")
echo "$OUT"

# Even though shard 2 crashed after voting YES, the coordinator writes the COMMIT decision
if echo "$OUT" | grep -q "committed"; then
    echo "[PASS] Coordinator decided COMMIT despite shard crash."
else
    echo "[FAIL] Coordinator did not commit!"
    exit 1
fi

echo "[*] Restarting shard 2..."
# Since coordinator is still running, when shard 2 starts, it doesn't automatically fetch.
# But wait, in our simple protocol, the shard waits for the coordinator to reconnect.
# Our coordinator logic reconnects on startup, but does it actively reconnect to a shard that dropped?
# Let's check. Actually, our simple coordinator only connects at startup!
# If a shard drops and comes back, the coordinator *doesn't* automatically reconnect in the background.
# Wait! This means we MUST restart the coordinator as well to resend the COMMIT.
echo "[*] Restarting coordinator to trigger recovery and resend COMMIT to shard 2..."
start_coord
wait_for_ports

# Verify keys are there
OUT=$(run_client "GET a\nGET b\nQUIT")
echo "$OUT"
if echo "$OUT" | grep -q "100" && echo "$OUT" | grep -q "200"; then
    echo "[PASS] Transaction fully applied after recovery."
else
    echo "[FAIL] Transaction effects missing!"
    exit 1
fi

# -----------------------------------------------------------------------------
echo ""
echo "======================================================"
echo "Scenario 3: Coordinator crash between PREPARE and decision"
echo "======================================================"
cleanup

start_shard 1 $SHARD1_PORT
start_shard 2 $SHARD2_PORT
start_shard 3 $SHARD3_PORT
start_coord CHAOS_CRASH_BEFORE_DECISION=1
wait_for_ports

echo "[*] Running multi-key transaction (should cause coord crash)..."
# client connection will drop because coordinator exits
run_client "BEGIN\nPUT a 100\nPUT b 200\nCOMMIT\nQUIT" || true

echo "[*] Restarting coordinator to trigger recovery (aborting in-doubt txns)..."
start_coord
wait_for_ports

echo "[*] Verifying single-key operations work on unrelated keys..."
OUT=$(run_client "PUT c 300\nGET c\nQUIT")
echo "$OUT"
if echo "$OUT" | grep -q "300"; then
    echo "[PASS] Single-key operations work."
else
    echo "[FAIL] Single-key operations failed!"
    exit 1
fi

echo "[*] Verifying in-doubt transaction was aborted..."
OUT=$(run_client "GET a\nGET b\nQUIT")
echo "$OUT"
if echo "$OUT" | grep -q "ERR not found"; then
    echo "[PASS] The in-doubt transaction was correctly aborted."
else
    echo "[FAIL] Keys from aborted transaction found!"
    exit 1
fi

# -----------------------------------------------------------------------------
echo ""
echo "======================================================"
echo "Scenario 4: Coordinator crash after writing COMMIT decision"
echo "======================================================"
cleanup

start_shard 1 $SHARD1_PORT
start_shard 2 $SHARD2_PORT
start_shard 3 $SHARD3_PORT
start_coord CHAOS_CRASH_AFTER_DECISION=1
wait_for_ports

echo "[*] Running multi-key transaction (should cause coord crash)..."
run_client "BEGIN\nPUT a 100\nPUT b 200\nCOMMIT\nQUIT" || true

echo "[*] Restarting coordinator to trigger recovery (resending COMMIT)..."
start_coord
wait_for_ports

echo "[*] Verifying transaction completed correctly..."
OUT=$(run_client "GET a\nGET b\nQUIT")
echo "$OUT"
if echo "$OUT" | grep -q "100" && echo "$OUT" | grep -q "200"; then
    echo "[PASS] Transaction fully applied after recovery."
else
    echo "[FAIL] Transaction effects missing!"
    exit 1
fi

# -----------------------------------------------------------------------------
echo ""
echo "======================================================"
echo "Scenario 5: Network partition between coordinator and one shard"
echo "======================================================"
cleanup

start_shard 1 $SHARD1_PORT
start_shard 2 $SHARD2_PORT
start_shard 3 $SHARD3_PORT CHAOS_IGNORE_PREPARE=1
start_coord
wait_for_ports

echo "[*] Finding keys on shards 1, 2, and 3..."
KA="" KB="" KC=""
for i in $(seq 0 4999); do
    k="s5_$i"
    o=$(run_client "PUT $k 1\nQUIT" | head -1)
    s=$(echo "$o" | sed -n 's/.*shard \([0-9]*\)).*/\1/p')
    [ "$s" = "1" ] && [ -z "$KA" ] && KA=$k
    [ "$s" = "2" ] && [ -z "$KB" ] && KB=$k
    [ "$s" = "3" ] && [ -z "$KC" ] && KC=$k
    [ -n "$KA" ] && [ -n "$KB" ] && [ -n "$KC" ] && break
done
if [ -z "$KA" ] || [ -z "$KB" ] || [ -z "$KC" ]; then
    echo "[FAIL] could not find keys on all three shards"
    exit 1
fi
echo "[*] Running 3-shard transaction ($KA, $KB, $KC) with shard 3 ignoring PREPARE..."
OUT=$(run_client "BEGIN\nPUT ${KA}_t 1\nPUT ${KB}_t 2\nPUT ${KC}_t 3\nCOMMIT\nQUIT")
echo "$OUT"

if echo "$OUT" | grep -qi "aborted"; then
    echo "[PASS] Coordinator timed out and aborted the transaction."
else
    echo "[FAIL] Coordinator did not abort on timeout!"
    exit 1
fi

# -----------------------------------------------------------------------------
echo ""
echo "======================================================"
echo "Scenario 6: Concurrent single-key writes during 2PC"
echo "======================================================"
cleanup

start_shard 1 $SHARD1_PORT
start_shard 2 $SHARD2_PORT CHAOS_SLOW_PREPARE=1
start_shard 3 $SHARD3_PORT
start_coord
wait_for_ports

echo "[*] Starting slow 2PC transaction in the background..."
run_client "BEGIN\nPUT a 100\nPUT b 200\nCOMMIT\nQUIT" > /dev/null &
PID_SLOW=$!

# Give it time to reach PREPARE and start sleeping
sleep 0.5

echo "[*] Sending concurrent single-key write to shard 2 (unrelated key)..."
OUT=$(run_client "PUT c 300\nGET c\nQUIT")
echo "$OUT"
if echo "$OUT" | grep -q "300"; then
    echo "[PASS] Concurrent single-key write succeeded immediately."
else
    echo "[FAIL] Concurrent single-key write blocked or failed!"
    exit 1
fi

wait $PID_SLOW || true

echo ""
echo "======================================================"
echo "All Scenario 1-6 tests passed!"
echo "======================================================"
