#include "proto.hpp"
#include "ring.hpp"
#include "wal.hpp"

#include <arpa/inet.h>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <map>
#include <netdb.h>
#include <netinet/in.h>
#include <set>
#include <sstream>
#include <stdexcept>
#include <string>
#include <sys/socket.h>
#include <unistd.h>
#include <vector>
#include <fcntl.h>
#include <mutex>
#include <thread>
#include <unordered_map>

// =============================================================================
// coord.cpp  —  Coordinator process (Phase 1 + Phase 2: Two-Phase Commit)
// =============================================================================

struct ShardConn {
    int         id;
    std::string host;
    int         port;
    int         fd = -1;
};

// ── Phase 2: Transaction state ───────────────────────────────────────────────

struct CoordOp {
    uint8_t     op_type;  // 1=PUT, 2=DEL
    std::string key;
    std::string val;
    int         shard_id;
};

struct TxnState {
    int                  client_fd;
    std::vector<CoordOp> ops;
    std::set<int>        shards;   // shard IDs involved
};

// =============================================================================
// Global coordinator state
// =============================================================================

static Hashring                           g_ring;
static std::vector<ShardConn>            g_shards;
static std::map<int, ShardConn *>        g_shard_map;
static std::map<std::string, int>        g_key_shard;
static int                               g_coord_port = 0;

// Counters
static long g_puts = 0, g_gets = 0, g_dels = 0;

// Phase 2 state
static std::unordered_map<uint32_t, TxnState> g_txns;
static uint32_t g_next_tx_id = 1;
static WAL g_coord_wal;   // coordinator's own WAL for decisions
static long g_committed_txns = 0;
static long g_aborted_txns = 0;

static std::mutex g_state_mu;                       // g_txns, g_key_shard, counters
static std::unordered_map<int, std::mutex> g_shard_mu;  // one lock per shard TCP conn

static constexpr int PREPARE_TIMEOUT_SEC = 5;

static std::string shard_list_str(const std::set<int> &shards) {
    std::string s = "[";
    bool first = true;
    for (int sid : shards) {
        if (!first) s += ", ";
        s += std::to_string(sid);
        first = false;
    }
    s += "]";
    return s;
}

// PREPARE round-trip under per-shard lock (timeout on recv).
static bool shard_prepare_vote(int shard_id, uint32_t tx_id, int cfd) {
    ShardConn *sc = find_shard(shard_id);
    if (!sc) {
        client_send(cfd, "PREPARE: shard " + std::to_string(shard_id) + " -> NO\n");
        return false;
    }
    std::lock_guard<std::mutex> lk(shard_lock(shard_id));
    if (!reconnect_shard(sc)) {
        client_send(cfd, "PREPARE: shard " + std::to_string(shard_id) + " -> NO\n");
        return false;
    }
    struct timeval tv;
    tv.tv_sec = PREPARE_TIMEOUT_SEC;
    tv.tv_usec = 0;
    setsockopt(sc->fd, SOL_SOCKET, SO_RCVTIMEO, (const char *)&tv, sizeof tv);

    bool ok = false;
    try {
        send_msg(sc->fd, PREPARE, tx_id, std::vector<uint8_t>{});
        MsgHeader r{};
        std::vector<uint8_t> rb;
        ok = recv_msg(sc->fd, r, rb) && !rb.empty() && rb[0] == 1;
    } catch (...) {
        ok = false;
        sc->fd = -1;
    }
    client_send(cfd, "PREPARE: shard " + std::to_string(shard_id) + " -> "
               + (ok ? "YES" : "NO") + "\n");
    return ok;
}

static bool shard_decision_ack(int shard_id, MsgType decision, uint32_t tx_id,
                               int cfd, bool verbose)
{
    ShardConn *sc = find_shard(shard_id);
    if (!sc) return false;
    std::lock_guard<std::mutex> lk(shard_lock(shard_id));
    if (!reconnect_shard(sc)) return false;
    try {
        send_msg(sc->fd, decision, tx_id, std::vector<uint8_t>{});
        MsgHeader r{};
        std::vector<uint8_t> rb;
        if (!recv_msg(sc->fd, r, rb)) { sc->fd = -1; return false; }
        if (verbose) {
            const char *label = (decision == COMMIT_TXN) ? "COMMIT" : "ABORT";
            client_send(cfd, std::string(label) + ": shard " + std::to_string(shard_id)
                       + " -> ACK\n");
        }
        return true;
    } catch (...) {
        sc->fd = -1;
        return false;
    }
}

// =============================================================================
// Argument parsing
// =============================================================================

static void usage(const char *prog) {
    fprintf(stderr,
            "Usage: %s --port <port> --shards <id@host:port,...>\n"
            "Example: %s --port 6001 "
            "--shards 1@localhost:7001,2@localhost:7002,3@localhost:7003\n",
            prog, prog);
    exit(1);
}

static std::vector<ShardConn> parse_shards(const std::string &spec) {
    std::vector<ShardConn> result;
    std::istringstream ss(spec);
    std::string token;
    while (std::getline(ss, token, ',')) {
        size_t at  = token.find('@');
        size_t col = token.rfind(':');
        if (at == std::string::npos || col == std::string::npos || col < at)
            throw std::invalid_argument("bad shard spec: " + token);
        ShardConn sc;
        sc.id   = std::stoi(token.substr(0, at));
        sc.host = token.substr(at + 1, col - at - 1);
        sc.port = std::stoi(token.substr(col + 1));
        result.push_back(sc);
    }
    if (result.empty()) throw std::invalid_argument("empty shard list");
    return result;
}

// =============================================================================
// TCP helpers
// =============================================================================

static int tcp_connect(const std::string &host, int port) {
    addrinfo hints{}, *res = nullptr;
    hints.ai_family   = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    std::string port_str = std::to_string(port);
    if (getaddrinfo(host.c_str(), port_str.c_str(), &hints, &res) != 0) return -1;
    int fd = socket(res->ai_family, res->ai_socktype, res->ai_protocol);
    if (fd < 0) { freeaddrinfo(res); return -1; }
    if (connect(fd, res->ai_addr, res->ai_addrlen) != 0) {
        close(fd); freeaddrinfo(res); return -1;
    }
    freeaddrinfo(res);
    
    struct timeval tv;
    tv.tv_sec = PREPARE_TIMEOUT_SEC;
    tv.tv_usec = 0;
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, (const char *)&tv, sizeof tv);
    
    return fd;
}

static void client_send(int fd, const std::string &s) {
    write_exact(fd, s.data(), s.size());
}

// =============================================================================
// Shard helpers
// =============================================================================

static ShardConn *find_shard(int id) {
    auto it = g_shard_map.find(id);
    return (it == g_shard_map.end()) ? nullptr : it->second;
}

static std::mutex &shard_lock(int shard_id) {
    return g_shard_mu.at(shard_id);
}

static bool reconnect_shard(ShardConn *sc) {
    if (!sc) return false;
    if (sc->fd >= 0) return true;
    sc->fd = tcp_connect(sc->host, sc.port);
    if (sc->fd >= 0)
        printf("[coord] reconnected to shard %d (%s:%d)\n",
               sc->id, sc.host.c_str(), sc.port);
    return sc->fd >= 0;
}

static bool shard_roundtrip(int shard_id, MsgType req, uint32_t tx_id,
                            const std::vector<uint8_t> &body,
                            MsgHeader &rh, std::vector<uint8_t> &rb,
                            std::string &err_out)
{
    ShardConn *sc = find_shard(shard_id);
    if (!sc) { err_out = "unknown shard"; return false; }
    std::lock_guard<std::mutex> lk(shard_lock(shard_id));
    if (!reconnect_shard(sc)) { err_out = "shard unavailable"; return false; }
    try {
        roundtrip(sc->fd, req, tx_id, body, rh, rb);
        return true;
    } catch (const std::exception &e) {
        err_out = e.what();
        sc->fd = -1;
        return false;
    }
}

static bool shard_put(int shard_id, const std::string &key,
                       const std::string &val, std::string &err_out) {
    MsgHeader rh{}; std::vector<uint8_t> rb;
    if (!shard_roundtrip(shard_id, PUT_ONE, 0, build_put_one(key, val), rh, rb, err_out))
        return false;
    return parse_simple_resp(rb, err_out);
}

static bool shard_get(int shard_id, const std::string &key,
                       std::string &val_out, std::string &err_out) {
    MsgHeader rh{}; std::vector<uint8_t> rb;
    if (!shard_roundtrip(shard_id, GET_ONE, 0, build_get_one(key), rh, rb, err_out))
        return false;
    if (!parse_get_resp(rb, val_out)) { err_out = "not found"; return false; }
    return true;
}

static bool shard_del(int shard_id, const std::string &key, std::string &err_out) {
    MsgHeader rh{}; std::vector<uint8_t> rb;
    if (!shard_roundtrip(shard_id, DEL_ONE, 0, build_del_one(key), rh, rb, err_out))
        return false;
    return parse_simple_resp(rb, err_out);
}

// =============================================================================
// Phase 1: Single-key command handlers
// =============================================================================

static void cmd_put(int cfd, const std::string &key, const std::string &val) {
    int sid = g_ring.lookup(key);
    std::string err;
    if (shard_put(sid, key, val, err)) {
        std::lock_guard<std::mutex> lk(g_state_mu);
        g_key_shard[key] = sid;
        g_puts++;
        client_send(cfd, "OK (shard " + std::to_string(sid) + ")\n");
    } else { client_send(cfd, "ERR " + err + "\n"); }
}

static void cmd_get(int cfd, const std::string &key) {
    int sid = g_ring.lookup(key);
    std::string val, err;
    if (shard_get(sid, key, val, err)) {
        { std::lock_guard<std::mutex> lk(g_state_mu); g_gets++; }
        client_send(cfd, val + " (shard " + std::to_string(sid) + ")\n");
    } else { client_send(cfd, "ERR " + err + "\n"); }
}

static void cmd_delete(int cfd, const std::string &key) {
    int sid = g_ring.lookup(key);
    std::string err;
    if (shard_del(sid, key, err)) {
        std::lock_guard<std::mutex> lk(g_state_mu);
        g_key_shard.erase(key);
        g_dels++;
        client_send(cfd, "OK (shard " + std::to_string(sid) + ")\n");
    } else { client_send(cfd, "ERR " + err + "\n"); }
}

static void cmd_keys(int cfd) {
    std::lock_guard<std::mutex> lk(g_state_mu);
    if (g_key_shard.empty()) { client_send(cfd, "(no keys)\n"); return; }
    for (auto &[key, sid] : g_key_shard)
        client_send(cfd, key + " -> shard " + std::to_string(sid) + "\n");
}

static void cmd_stats(int cfd) {
    int connected = 0;
    for (auto &sc : g_shards) if (sc.fd >= 0) connected++;
    std::map<int, std::vector<std::string>> shard_keys;
    long puts, gets, dels, active, committed, aborted;
    size_t keys_tracked = 0;
    {
        std::lock_guard<std::mutex> lk(g_state_mu);
        keys_tracked = g_key_shard.size();
        for (auto &[k, s] : g_key_shard) shard_keys[s].push_back(k);
        puts = g_puts; gets = g_gets; dels = g_dels;
        active = static_cast<long>(g_txns.size());
        committed = g_committed_txns;
        aborted = g_aborted_txns;
    }
    client_send(cfd, "coordinator:     1\n");
    client_send(cfd, "shards total:    " + std::to_string(g_shards.size()) + "\n");
    client_send(cfd, "shards up:       " + std::to_string(connected) + "\n");
    client_send(cfd, "keys tracked:    " + std::to_string(keys_tracked) + "\n");
    client_send(cfd, "puts:            " + std::to_string(puts) + "\n");
    client_send(cfd, "gets:            " + std::to_string(gets) + "\n");
    client_send(cfd, "deletes:         " + std::to_string(dels) + "\n");
    client_send(cfd, "active txns:     " + std::to_string(active) + "\n");
    client_send(cfd, "committed txns:  " + std::to_string(committed) + "\n");
    client_send(cfd, "aborted txns:    " + std::to_string(aborted) + "\n");
    for (auto &sc : g_shards) {
        std::string line = "shard " + std::to_string(sc.id) + ":  "
                         + sc.host + ":" + std::to_string(sc.port)
                         + "  " + (sc.fd >= 0 ? "UP" : "DOWN");
        auto &keys = shard_keys[sc.id];
        if (!keys.empty()) {
            line += "  keys=[";
            for (size_t i = 0; i < keys.size(); i++) { if (i) line += ","; line += keys[i]; }
            line += "]";
        }
        line += "\n";
        client_send(cfd, line);
    }
}

// =============================================================================
// Phase 2: Transaction command handlers (Two-Phase Commit)
// =============================================================================

// ── STAGE a PUT inside a transaction ─────────────────────────────────────────

static void txn_stage_put(int cfd, uint32_t tx_id,
                           const std::string &key, const std::string &val)
{
    int shard_id = g_ring.lookup(key);

    std::vector<uint8_t> body;
    body.push_back(1);
    encode_str(body, key);
    encode_str(body, val);

    MsgHeader rh{}; std::vector<uint8_t> rb;
    std::string err;
    if (!shard_roundtrip(shard_id, STAGE, tx_id, body, rh, rb, err)) {
        client_send(cfd, "ERR staging failed: " + err + "\n");
        return;
    }
    if (!parse_simple_resp(rb, err)) {
        client_send(cfd, "ERR staging failed: " + err + "\n");
        return;
    }

    std::lock_guard<std::mutex> lk(g_state_mu);
    auto &txn = g_txns[tx_id];
    txn.ops.push_back({1, key, val, shard_id});
    txn.shards.insert(shard_id);
    client_send(cfd, "staged on shard " + std::to_string(shard_id) + "\n");
}

// ── STAGE a DELETE inside a transaction ──────────────────────────────────────

static void txn_stage_del(int cfd, uint32_t tx_id, const std::string &key) {
    int shard_id = g_ring.lookup(key);

    std::vector<uint8_t> body;
    body.push_back(2);
    encode_str(body, key);

    MsgHeader rh{}; std::vector<uint8_t> rb;
    std::string err;
    if (!shard_roundtrip(shard_id, STAGE, tx_id, body, rh, rb, err)) {
        client_send(cfd, "ERR staging failed: " + err + "\n");
        return;
    }
    if (!parse_simple_resp(rb, err)) {
        client_send(cfd, "ERR staging failed: " + err + "\n");
        return;
    }

    std::lock_guard<std::mutex> lk(g_state_mu);
    auto &txn = g_txns[tx_id];
    txn.ops.push_back({2, key, "", shard_id});
    txn.shards.insert(shard_id);
    client_send(cfd, "staged on shard " + std::to_string(shard_id) + "\n");
}

// ── COMMIT: run the full 2PC protocol ────────────────────────────────────────

static void txn_commit(int cfd, uint32_t tx_id) {
    auto it = g_txns.find(tx_id);
    if (it == g_txns.end()) {
        client_send(cfd, "ERR no active transaction\n"); return;
    }
    TxnState &txn = it->second;

    if (txn.ops.empty()) {
        g_txns.erase(it);
        client_send(cfd, "OK (tx " + std::to_string(tx_id) + " committed, empty)\n");
        return;
    }

    std::vector<uint8_t> empty_body;

    // ── Single-shard optimization: skip PREPARE ──────────────────────────
    if (txn.shards.size() == 1) {
        int sid = *txn.shards.begin();
        MsgHeader rh{}; std::vector<uint8_t> rb;
        std::string err;
        if (!shard_roundtrip(sid, COMMIT_TXN, tx_id, empty_body, rh, rb, err)) {
            client_send(cfd, "ERR shard down during commit\n");
            g_txns.erase(it);
            return;
        }
        {
            std::lock_guard<std::mutex> lk(g_state_mu);
            for (auto &op : txn.ops) {
                if (op.op_type == 1) g_key_shard[op.key] = op.shard_id;
                else g_key_shard.erase(op.key);
            }
            g_txns.erase(it);
            g_committed_txns++;
        }
        client_send(cfd, "OK (tx_id=" + std::to_string(tx_id)
                   + " committed, " + std::to_string(txn.ops.size())
                   + " keys, single-shard)\n");
        return;
    }

    client_send(cfd, "PREPARE: sent to shards " + shard_list_str(txn.shards) + "\n");
    printf("[coord] 2PC tx %u: sending PREPARE to %zu shards\n",
           tx_id, txn.shards.size());

    bool all_yes = true;
    for (int sid : txn.shards) {
        if (!shard_prepare_vote(sid, tx_id, cfd))
            all_yes = false;
    }

    client_send(cfd, std::string("DECISION: ") + (all_yes ? "COMMIT" : "ABORT") + "\n");
    printf("[coord] 2PC tx %u: decision = %s\n", tx_id, all_yes ? "COMMIT" : "ABORT");

    if (all_yes && getenv("CHAOS_CRASH_BEFORE_DECISION")) {
        printf("[coord] CHAOS_CRASH_BEFORE_DECISION set — exiting before WAL for tx %u\n", tx_id);
        exit(1);
    }

    // ── Phase 2: Write decision to coordinator WAL BEFORE sending ────────
    // This is the critical safety guarantee of 2PC.
    if (g_coord_wal.is_open()) {
        if (all_yes) g_coord_wal.append_coord_commit_decision(tx_id, txn.shards);
        else         g_coord_wal.append_coord_abort_decision(tx_id, txn.shards);
    }

    if (all_yes && getenv("CHAOS_CRASH_AFTER_DECISION")) {
        printf("[coord] CHAOS_CRASH_AFTER_DECISION set — exiting after WAL for tx %u\n", tx_id);
        exit(1);
    }

    MsgType decision = all_yes ? COMMIT_TXN : ABORT_TXN;
    client_send(cfd, std::string(all_yes ? "COMMIT" : "ABORT") + ": sent to shards "
               + shard_list_str(txn.shards) + "\n");

    for (int sid : txn.shards)
        shard_decision_ack(sid, decision, tx_id, cfd, true);

    if (g_coord_wal.is_open()) g_coord_wal.append_coord_done(tx_id);

    {
        std::lock_guard<std::mutex> lk(g_state_mu);
        if (all_yes) {
            for (auto &op : txn.ops) {
                if (op.op_type == 1) g_key_shard[op.key] = op.shard_id;
                else g_key_shard.erase(op.key);
            }
            g_committed_txns++;
        } else {
            g_aborted_txns++;
        }
        g_txns.erase(it);
    }

    if (all_yes)
        client_send(cfd, "OK (tx_id=" + std::to_string(tx_id) + " committed, "
                   + std::to_string(txn.ops.size()) + " keys across "
                   + std::to_string(txn.shards.size()) + " shards)\n");
    else
        client_send(cfd, "(tx_id=" + std::to_string(tx_id) + " aborted, no keys modified)\n");
}

// ── ABORT: discard all staged ops ────────────────────────────────────────────

static void txn_abort(int cfd, uint32_t tx_id, bool from_fail_cmd = false) {
    auto it = g_txns.find(tx_id);
    if (it == g_txns.end()) {
        client_send(cfd, "ERR no active transaction\n"); return;
    }
    TxnState &txn = it->second;

    if (from_fail_cmd)
        client_send(cfd, "aborting tx_id=" + std::to_string(tx_id) + "...\n");

    if (g_coord_wal.is_open()) g_coord_wal.append_coord_abort_decision(tx_id, txn.shards);

    std::vector<uint8_t> empty_body;
    if (!txn.shards.empty())
        client_send(cfd, "ABORT: sent to shards " + shard_list_str(txn.shards) + "\n");

    for (int sid : txn.shards)
        shard_decision_ack(sid, ABORT_TXN, tx_id, cfd, true);

    if (g_coord_wal.is_open()) g_coord_wal.append_coord_done(tx_id);

    {
        std::lock_guard<std::mutex> lk(g_state_mu);
        g_txns.erase(it);
        g_aborted_txns++;
    }
    client_send(cfd, "(tx_id=" + std::to_string(tx_id) + " aborted, no keys modified)\n");
}

// =============================================================================
// Client connection loop (Phase 1 + Phase 2 commands)
// =============================================================================

static void handle_client(int client_fd) {
    std::string line_buf;
    char ch;
    uint32_t active_tx_id = 0;  // 0 = no active transaction

    auto read_line = [&]() -> bool {
        line_buf.clear();
        while (true) {
            ssize_t r = read(client_fd, &ch, 1);
            if (r <= 0) return false;
            if (ch == '\n') return true;
            if (ch != '\r') line_buf += ch;
        }
    };

    while (read_line()) {
        if (line_buf.empty()) continue;

        std::istringstream iss(line_buf);
        std::string cmd;
        iss >> cmd;
        for (char &c : cmd) c = static_cast<char>(toupper(c));

        if (cmd == "PUT") {
            std::string key, val;
            if (!(iss >> key >> val)) {
                client_send(client_fd, "ERR usage: PUT <key> <value>\n"); continue;
            }
            if (active_tx_id != 0)
                txn_stage_put(client_fd, active_tx_id, key, val);
            else
                cmd_put(client_fd, key, val);

        } else if (cmd == "GET") {
            std::string key;
            if (!(iss >> key)) {
                client_send(client_fd, "ERR usage: GET <key>\n"); continue;
            }
            cmd_get(client_fd, key);

        } else if (cmd == "DELETE" || cmd == "DEL") {
            std::string key;
            if (!(iss >> key)) {
                client_send(client_fd, "ERR usage: DELETE <key>\n"); continue;
            }
            if (active_tx_id != 0)
                txn_stage_del(client_fd, active_tx_id, key);
            else
                cmd_delete(client_fd, key);

        } else if (cmd == "BEGIN") {
            if (active_tx_id != 0) {
                client_send(client_fd, "ERR already in a transaction\n");
            } else {
                uint32_t new_id;
                {
                    std::lock_guard<std::mutex> lk(g_state_mu);
                    new_id = g_next_tx_id++;
                    TxnState txn;
                    txn.client_fd = client_fd;
                    g_txns[new_id] = txn;
                }
                active_tx_id = new_id;
                if (g_coord_wal.is_open()) g_coord_wal.append_coord_begin(active_tx_id);
                printf("[coord] BEGIN tx %u\n", active_tx_id);
                client_send(client_fd,
                    "txn started (tx_id=" + std::to_string(active_tx_id) + ")\n");
            }

        } else if (cmd == "FAIL") {
            if (active_tx_id == 0) {
                client_send(client_fd, "ERR no active transaction\n");
            } else {
                uint32_t tx = active_tx_id;
                active_tx_id = 0;
                txn_abort(client_fd, tx, true);
            }

        } else if (cmd == "COMMIT") {
            if (active_tx_id == 0) {
                client_send(client_fd, "ERR no active transaction\n");
            } else {
                txn_commit(client_fd, active_tx_id);
                active_tx_id = 0;
            }

        } else if (cmd == "ABORT") {
            if (active_tx_id == 0) {
                client_send(client_fd, "ERR no active transaction\n");
            } else {
                txn_abort(client_fd, active_tx_id);
                active_tx_id = 0;
            }

        } else if (cmd == "\\KEYS" || cmd == "\\K" || line_buf == "\\keys") {
            cmd_keys(client_fd);

        } else if (cmd == "\\STATS" || line_buf == "\\stats") {
            cmd_stats(client_fd);

        } else if (cmd == "QUIT" || cmd == "EXIT") {
            // If inside a txn, auto-abort
            if (active_tx_id != 0) {
                txn_abort(client_fd, active_tx_id);
                active_tx_id = 0;
            }
            client_send(client_fd, "BYE\n");
            break;

        } else {
            client_send(client_fd,
                "ERR unknown command '" + cmd + "'\n"
                "    commands: PUT GET DELETE BEGIN COMMIT ABORT FAIL \\keys \\stats QUIT\n");
        }
    }

    // Clean up if client disconnected mid-transaction
    if (active_tx_id != 0) {
        printf("[coord] client disconnected mid-tx %u, aborting\n", active_tx_id);
        txn_abort(client_fd, active_tx_id);
    }
}

// =============================================================================
// Startup
// =============================================================================

static void connect_to_shards() {
    for (auto &sc : g_shards) {
        g_shard_mu[sc.id];   // default-construct per-shard mutex
        sc.fd = tcp_connect(sc.host, sc.port);
        if (sc.fd >= 0)
            printf("[coord] connected to shard %d (%s:%d)\n", sc.id, sc.host.c_str(), sc.port);
        else
            printf("[coord] WARNING: could not connect to shard %d (%s:%d)\n",
                   sc.id, sc.host.c_str(), sc.port);
        g_shard_map[sc.id] = &sc;
    }
}

// =============================================================================
// main
// =============================================================================

int main(int argc, char *argv[]) {
    std::string shards_spec;
    std::string data_dir = "./coord_data";

    for (int i = 1; i < argc - 1; i++) {
        std::string arg = argv[i];
        if      (arg == "--port")   g_coord_port = std::atoi(argv[++i]);
        else if (arg == "--shards") shards_spec  = argv[++i];
        else if (arg == "--data")   data_dir     = argv[++i];
    }
    if (g_coord_port <= 0 || shards_spec.empty()) usage(argv[0]);

    // Parse shard list
    try { g_shards = parse_shards(shards_spec); }
    catch (const std::exception &e) {
        fprintf(stderr, "[coord] bad --shards spec: %s\n", e.what()); return 1;
    }

    // Build ring
    std::vector<ShardInfo> shard_infos;
    for (auto &sc : g_shards)
        shard_infos.push_back({sc.id, "shard" + std::to_string(sc.id)});
    g_ring.build(shard_infos);
    printf("[coord] ring built: %zu shards, %d vnodes each (%zu total)\n",
           g_shards.size(), Hashring::DEFAULT_VNODES, g_ring.size());

    // Create coord data dir and open coordinator WAL
    std::string mkdir_cmd = "mkdir -p " + data_dir;
    system(mkdir_cmd.c_str());
    std::string wal_path = data_dir + "/coord.wal";

    std::unordered_map<uint32_t, WAL::CoordDecision> pending_decisions;
    std::set<uint32_t> pending_begins;
    uint32_t max_tx_id = 0;
    try {
        WAL::replay_coord(wal_path, pending_decisions, pending_begins, max_tx_id);
        if (max_tx_id >= g_next_tx_id) g_next_tx_id = max_tx_id + 1;
    } catch (const std::exception &e) {
        fprintf(stderr, "[coord] WAL replay failed: %s\n", e.what());
    }

    try { g_coord_wal.open(wal_path); }
    catch (const std::exception &e) {
        fprintf(stderr, "[coord] WAL open failed: %s\n", e.what());
    }

    // Connect to shards
    connect_to_shards();

    // Recover pending transactions
    for (auto &[tx_id, dec] : pending_decisions) {
        printf("[coord] recovering tx %u: decision=%s, %zu shards\n",
               tx_id, dec.commit ? "COMMIT" : "ABORT", dec.shards.size());
        std::vector<uint8_t> empty_body;
        MsgType decision_msg = dec.commit ? COMMIT_TXN : ABORT_TXN;
        for (int sid : dec.shards)
            shard_decision_ack(sid, decision_msg, tx_id, -1, false);
        if (g_coord_wal.is_open()) g_coord_wal.append_coord_done(tx_id);
    }

    // Abort incomplete transactions (TX_BEGIN with no decision)
    for (uint32_t tx_id : pending_begins) {
        printf("[coord] aborting incomplete tx %u on startup\n", tx_id);
        std::vector<uint8_t> empty_body;
        for (auto &sc : g_shards)
            shard_decision_ack(sc.id, ABORT_TXN, tx_id, -1, false);
        if (g_coord_wal.is_open()) {
            g_coord_wal.append_coord_abort_decision(tx_id, {});
            g_coord_wal.append_coord_done(tx_id);
        }
    }

    // Create TCP listener for clients
    int listen_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd < 0) { perror("socket"); return 1; }
    int opt = 1;
    setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
    sockaddr_in addr{};
    addr.sin_family      = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port        = htons(static_cast<uint16_t>(g_coord_port));
    if (bind(listen_fd, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) < 0) {
        perror("bind"); return 1;
    }
    if (listen(listen_fd, 16) < 0) { perror("listen"); return 1; }
    printf("[coord] ready on port %d\n", g_coord_port);

    // Accept client connections (one thread per client — Phase 3 scenario 6)
    while (true) {
        sockaddr_in peer{}; socklen_t peer_len = sizeof(peer);
        int client_fd = accept(listen_fd, reinterpret_cast<sockaddr *>(&peer), &peer_len);
        if (client_fd < 0) { perror("accept"); continue; }
        char peer_ip[INET_ADDRSTRLEN];
        inet_ntop(AF_INET, &peer.sin_addr, peer_ip, sizeof(peer_ip));
        printf("[coord] client connected from %s\n", peer_ip);
        std::thread([client_fd, peer_ip]() {
            handle_client(client_fd);
            close(client_fd);
            printf("[coord] client disconnected from %s\n", peer_ip);
        }).detach();
    }
    close(listen_fd);
    return 0;
}