// wal_replay_test.cpp — hand-crafted WAL replay states (manual § tests/)

#include "../src/wal.hpp"

#include <cstdio>
#include <filesystem>
#include <string>
#include <unordered_map>

static int tests_run = 0;
static int tests_passed = 0;

#define CHECK(expr)                                                            \
    do {                                                                       \
        tests_run++;                                                           \
        if (expr) {                                                            \
            tests_passed++;                                                    \
            printf("  [PASS] %s\n", #expr);                                   \
        } else {                                                               \
            printf("  [FAIL] %s  (line %d)\n", #expr, __LINE__);              \
        }                                                                      \
    } while (0)

static const char *TMP = "./test_wal_replay.tmp";

static void test_single_put_replay() {
    printf("\n--- SINGLE_PUT replay ---\n");
    std::filesystem::remove(TMP);

    {
        WAL w;
        w.open(TMP);
        w.append_single_put("k1", "v1");
        w.append_single_put("k2", "v2");
    }

    std::unordered_map<std::string, std::string> store;
    std::unordered_map<uint32_t, std::vector<StagedOp>> staged;
    int n = WAL::replay(TMP, store, staged);
    CHECK(n == 2);
    CHECK(store["k1"] == "v1");
    CHECK(store["k2"] == "v2");
    CHECK(staged.empty());
}

static void test_prepare_in_doubt() {
    printf("\n--- TXN_PREPARE in-doubt ---\n");
    std::filesystem::remove(TMP);

    StagedOp op{1, "txkey", "txval", ""};
    {
        WAL w;
        w.open(TMP);
        w.append_txn_prepare(99, {op});
    }

    std::unordered_map<std::string, std::string> store;
    std::unordered_map<uint32_t, std::vector<StagedOp>> staged;
    WAL::replay(TMP, store, staged);
    CHECK(staged.count(99) == 1);
    CHECK(staged[99].size() == 1);
    CHECK(staged[99][0].key == "txkey");
    CHECK(store.count("txkey") == 0);
}

static void test_prepare_then_commit() {
    printf("\n--- TXN_PREPARE + COMMIT ---\n");
    std::filesystem::remove(TMP);

    StagedOp op{1, "committed", "yes", ""};
    {
        WAL w;
        w.open(TMP);
        w.append_txn_prepare(1, {op});
        w.append_txn_commit(1);
    }

    std::unordered_map<std::string, std::string> store;
    std::unordered_map<uint32_t, std::vector<StagedOp>> staged;
    WAL::replay(TMP, store, staged);
    CHECK(store["committed"] == "yes");
    CHECK(staged.empty());
}

static void test_prepare_then_abort() {
    printf("\n--- TXN_PREPARE + ABORT ---\n");
    std::filesystem::remove(TMP);

    StagedOp op{1, "gone", "nope", ""};
    {
        WAL w;
        w.open(TMP);
        w.append_txn_prepare(2, {op});
        w.append_txn_abort(2);
    }

    std::unordered_map<std::string, std::string> store;
    std::unordered_map<uint32_t, std::vector<StagedOp>> staged;
    WAL::replay(TMP, store, staged);
    CHECK(store.count("gone") == 0);
    CHECK(staged.empty());
}

int main() {
    printf("=== WAL replay tests ===\n");
    test_single_put_replay();
    test_prepare_in_doubt();
    test_prepare_then_commit();
    test_prepare_then_abort();

    std::filesystem::remove(TMP);
    printf("\n=== %d / %d passed ===\n", tests_passed, tests_run);
    return (tests_passed == tests_run) ? 0 : 1;
}
