# =============================================================================
# shardkv — Sharded Key-Value Store with Two-Phase Commit
# =============================================================================
# Targets:
#   make           build all binaries
#   make test      build and run all unit tests
#   make clean     remove all build artifacts
#   make dirs      create build directories (called automatically)
#
# Binaries produced in bin/:
#   bin/shardkv        shard server
#   bin/shardkv-coord  coordinator
#   bin/shardkv-cli    client REPL
#   bin/ring_test      ring unit tests
# =============================================================================

CXX      := g++
CXXFLAGS := -std=c++17 -O2 -Wall -Wextra -I src
LDFLAGS  :=

SRC := src
TST := tests
BIN := bin

# --------------------------------------------------------------------------
# Sources for each binary
# --------------------------------------------------------------------------

# shard needs wal.cpp because WAL methods are defined there, not in the header
SHARD_SRC := $(SRC)/shard.cpp $(SRC)/wal.cpp

COORD_SRC := $(SRC)/coord.cpp $(SRC)/wal.cpp
CLI_SRC   := $(SRC)/cli.cpp
TEST_SRC       := $(TST)/ring_test.cpp
PROTO_TEST_SRC := $(TST)/proto_test.cpp
WAL_TEST_SRC   := $(TST)/wal_replay_test.cpp
BENCH_SRC      := $(TST)/benchmark.cpp

# Header-only files (not compiled directly, but tracked as dependencies)
HEADERS := $(SRC)/ring.hpp \
           $(SRC)/proto.hpp \
           $(SRC)/wal.hpp

# --------------------------------------------------------------------------
# Output binaries
# --------------------------------------------------------------------------

SHARD_BIN := $(BIN)/shardkv
COORD_BIN := $(BIN)/shardkv-coord
CLI_BIN   := $(BIN)/shardkv-cli
TEST_BIN       := $(BIN)/ring_test
PROTO_TEST_BIN := $(BIN)/proto_test
WAL_TEST_BIN   := $(BIN)/wal_replay_test
BENCH_BIN      := $(BIN)/benchmark

ALL_BINS  := $(SHARD_BIN) $(COORD_BIN) $(CLI_BIN) $(TEST_BIN) \
             $(PROTO_TEST_BIN) $(WAL_TEST_BIN) $(BENCH_BIN)

# --------------------------------------------------------------------------
# Phony targets
# --------------------------------------------------------------------------

.PHONY: all test test-unit txn-test chaos benchmark benchmark-run phase3 clean dirs

# --------------------------------------------------------------------------
# Default target — build everything
# --------------------------------------------------------------------------

all: dirs $(ALL_BINS)

# --------------------------------------------------------------------------
# Create output directory
# --------------------------------------------------------------------------

dirs:
	@mkdir -p $(BIN)

# --------------------------------------------------------------------------
# Binary rules
# --------------------------------------------------------------------------

# shard links shard.cpp + wal.cpp together (WAL methods live in wal.cpp)
$(SHARD_BIN): $(SHARD_SRC) $(HEADERS) | dirs
	$(CXX) $(CXXFLAGS) -o $@ $(SHARD_SRC) $(LDFLAGS)

$(COORD_BIN): $(COORD_SRC) $(HEADERS) | dirs
	$(CXX) $(CXXFLAGS) -pthread -o $@ $(COORD_SRC) $(LDFLAGS)

$(CLI_BIN): $(CLI_SRC) $(HEADERS) | dirs
	$(CXX) $(CXXFLAGS) -o $@ $(CLI_SRC) $(LDFLAGS)

$(TEST_BIN): $(TEST_SRC) $(SRC)/ring.hpp | dirs
	$(CXX) $(CXXFLAGS) -o $@ $(TEST_SRC) $(LDFLAGS)

$(PROTO_TEST_BIN): $(PROTO_TEST_SRC) $(HEADERS) | dirs
	$(CXX) $(CXXFLAGS) -o $@ $(PROTO_TEST_SRC) $(LDFLAGS)

$(WAL_TEST_BIN): $(WAL_TEST_SRC) $(SRC)/wal.cpp $(SRC)/wal.hpp | dirs
	$(CXX) $(CXXFLAGS) -o $@ $(WAL_TEST_SRC) $(SRC)/wal.cpp $(LDFLAGS)

$(BENCH_BIN): $(BENCH_SRC) $(SRC)/ring.hpp | dirs
	$(CXX) $(CXXFLAGS) -o $@ $(BENCH_SRC) $(LDFLAGS)

# --------------------------------------------------------------------------
# Test target — build test binary and run it
# --------------------------------------------------------------------------

test: test-unit

test-unit: $(TEST_BIN) $(PROTO_TEST_BIN) $(WAL_TEST_BIN)
	@echo ""
	@echo "Running unit tests..."
	@echo ""
	@./$(TEST_BIN); R=$$?; \
	./$(PROTO_TEST_BIN); P=$$?; \
	./$(WAL_TEST_BIN); W=$$?; \
	echo ""; \
	exit $$((R|P|W))

txn-test: all
	@chmod +x $(TST)/txn_test.sh
	@bash $(TST)/txn_test.sh

chaos: all
	@chmod +x chaos/chaos_test.sh
	@mkdir -p chaos/logs
	@bash chaos/chaos_test.sh 2>&1 | tee chaos/logs/chaos_latest.log; \
	EXIT=$${PIPESTATUS[0]}; exit $$EXIT

benchmark: all
	@echo "Start cluster manually, then: ./$(BENCH_BIN)"
	@echo "Or run automated: make benchmark-run"

benchmark-run: all
	@chmod +x $(TST)/benchmark_run.sh
	@mkdir -p chaos/logs
	@bash $(TST)/benchmark_run.sh

phase3: all
	@$(MAKE) chaos
	@$(MAKE) benchmark-run
	@echo ""
	@echo "Phase 3 complete. Logs: chaos/logs/chaos_latest.log chaos/logs/benchmark_latest.log"
	@echo "Export design.pdf from DESIGN.md before submitting."

# --------------------------------------------------------------------------
# Clean
# --------------------------------------------------------------------------

clean:
	rm -rf $(BIN)
	@echo "Cleaned build artifacts."