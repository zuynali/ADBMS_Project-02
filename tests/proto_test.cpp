// proto_test.cpp — message framing encode/decode round-trip (manual § tests/)

#include "../src/proto.hpp"

#include <cstdio>
#include <cstring>
#include <string>
#include <vector>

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

static void test_header_roundtrip() {
    printf("\n--- header encode/decode ---\n");
    MsgHeader in{};
    in.msg_len  = 42;
    in.msg_type = PUT_ONE;
    in.flags    = 0;
    in.tx_id    = 7;

    uint8_t buf[HEADER_SIZE];
    encode_header(buf, in);
    MsgHeader out = decode_header(buf);

    CHECK(out.msg_len == in.msg_len);
    CHECK(out.msg_type == in.msg_type);
    CHECK(out.flags == in.flags);
    CHECK(out.tx_id == in.tx_id);
}

static void test_put_one_body() {
    printf("\n--- PUT_ONE body ---\n");
    std::string key = "alice", val = "100";
    auto body = build_put_one(key, val);
    std::string k2, v2;
    parse_put_one(body, k2, v2);
    CHECK(k2 == key);
    CHECK(v2 == val);
}

static void test_get_one_body() {
    printf("\n--- GET_ONE body ---\n");
    std::string key = "bob";
    auto body = build_get_one(key);
    std::string k2;
    parse_get_one(body, k2);
    CHECK(k2 == key);
}

static void test_responses() {
    printf("\n--- response helpers ---\n");
    std::string err;
    CHECK(parse_simple_resp(build_resp_ok(), err));
    CHECK(!parse_simple_resp(build_resp_err("shard down"), err));
    CHECK(err == "shard down");

    std::string val;
    CHECK(parse_get_resp(build_get_resp(true, "42"), val));
    CHECK(val == "42");
    CHECK(!parse_get_resp(build_get_resp(false, ""), val));
}

int main() {
    printf("=== proto framing tests ===\n");
    test_header_roundtrip();
    test_put_one_body();
    test_get_one_body();
    test_responses();

    printf("\n=== %d / %d passed ===\n", tests_passed, tests_run);
    return (tests_passed == tests_run) ? 0 : 1;
}
