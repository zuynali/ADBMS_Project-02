#include <iostream>
#include <string>
#include <vector>
#include <chrono>
#include <arpa/inet.h>
#include <sys/socket.h>
#include <netdb.h>
#include <unistd.h>
#include "../src/ring.hpp"

// TCP helpers
static int tcp_connect(const char *host, int port) {
    addrinfo hints{}, *res = nullptr;
    hints.ai_family   = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    std::string port_str = std::to_string(port);
    if (getaddrinfo(host, port_str.c_str(), &hints, &res) != 0) return -1;
    int fd = socket(res->ai_family, res->ai_socktype, res->ai_protocol);
    if (fd < 0) { freeaddrinfo(res); return -1; }
    if (connect(fd, res->ai_addr, res->ai_addrlen) != 0) {
        close(fd); freeaddrinfo(res); return -1;
    }
    freeaddrinfo(res);
    return fd;
}

static bool read_line(int fd, std::string &out) {
    out.clear();
    char ch;
    while (true) {
        ssize_t r = read(fd, &ch, 1);
        if (r <= 0) return false;
        if (ch == '\n') return true;
        if (ch != '\r') out += ch;
    }
}

static void send_cmd(int fd, const std::string &cmd) {
    std::string s = cmd + "\n";
    write(fd, s.data(), s.size());
}

static std::string exec_cmd(int fd, const std::string &cmd) {
    send_cmd(fd, cmd);
    std::string resp;
    read_line(fd, resp);
    return resp;
}

// COMMIT/ABORT/FAIL emit multiple lines; read until final status line.
static void exec_cmd_multiline(int fd, const std::string &cmd) {
    send_cmd(fd, cmd);
    std::string line;
    while (read_line(fd, line)) {
        if (line.find("tx_id=") != std::string::npos &&
            (line.find("committed") != std::string::npos ||
             line.find("aborted") != std::string::npos))
            break;
        if (line.find("ERR ") == 0)
            break;
    }
}

int main() {
    std::cout << "Connecting to coordinator at localhost:6001..." << std::endl;
    int fd = tcp_connect("localhost", 6001);
    if (fd < 0) {
        std::cerr << "Failed to connect to coordinator. Is it running?" << std::endl;
        return 1;
    }

    // Build the same ring the coordinator has to predict shards
    Hashring ring;
    std::vector<ShardInfo> shard_infos = {
        {1, "shard1"}, {2, "shard2"}, {3, "shard3"}
    };
    ring.build(shard_infos);

    std::cout << "======================================================\n";
    std::cout << "1. Single-key PUTs\n";
    std::cout << "======================================================\n";
    std::cout << "[*] Firing 10,000 independent single-key PUTs..." << std::endl;
    auto start1 = std::chrono::high_resolution_clock::now();
    for (int i = 0; i < 10000; i++) {
        std::string key = "key_single_" + std::to_string(i);
        exec_cmd(fd, "PUT " + key + " val");
    }
    auto end1 = std::chrono::high_resolution_clock::now();
    double time1 = std::chrono::duration<double>(end1 - start1).count();
    std::cout << "    Time: " << time1 << " s\n";
    std::cout << "    Throughput: " << (10000.0 / time1) << " puts/sec\n\n";

    std::cout << "======================================================\n";
    std::cout << "2. Multi-key 2PC transactions (2 shards)\n";
    std::cout << "======================================================\n";
    std::vector<std::pair<std::string, std::string>> two_shard_txns;
    int k = 0;
    for (int i = 0; i < 1000; i++) {
        std::string k1, k2;
        int s1, s2;
        do {
            k1 = "k_2pc_" + std::to_string(k++);
            s1 = ring.lookup(k1);
        } while (false);
        do {
            k2 = "k_2pc_" + std::to_string(k++);
            s2 = ring.lookup(k2);
        } while (s2 == s1); // Ensure different shards
        two_shard_txns.push_back({k1, k2});
    }

    std::cout << "[*] Firing 1,000 multi-key 2PC transactions..." << std::endl;
    auto start2 = std::chrono::high_resolution_clock::now();
    for (const auto& txn : two_shard_txns) {
        exec_cmd(fd, "BEGIN");
        exec_cmd(fd, "PUT " + txn.first + " val");
        exec_cmd(fd, "PUT " + txn.second + " val");
        exec_cmd_multiline(fd, "COMMIT");
    }
    auto end2 = std::chrono::high_resolution_clock::now();
    double time2 = std::chrono::duration<double>(end2 - start2).count();
    std::cout << "    Time: " << time2 << " s\n";
    std::cout << "    Throughput: " << (1000.0 / time2) << " txns/sec\n\n";

    std::cout << "======================================================\n";
    std::cout << "3. Single-shard multi-key transactions\n";
    std::cout << "======================================================\n";
    std::vector<std::pair<std::string, std::string>> single_shard_txns;
    for (int i = 0; i < 1000; i++) {
        std::string k1, k2;
        int s1, s2;
        do {
            k1 = "k_1sh_" + std::to_string(k++);
            s1 = ring.lookup(k1);
        } while (false);
        do {
            k2 = "k_1sh_" + std::to_string(k++);
            s2 = ring.lookup(k2);
        } while (s2 != s1); // Ensure SAME shard
        single_shard_txns.push_back({k1, k2});
    }

    std::cout << "[*] Firing 1,000 single-shard multi-key transactions..." << std::endl;
    auto start3 = std::chrono::high_resolution_clock::now();
    for (const auto& txn : single_shard_txns) {
        exec_cmd(fd, "BEGIN");
        exec_cmd(fd, "PUT " + txn.first + " val");
        exec_cmd(fd, "PUT " + txn.second + " val");
        exec_cmd_multiline(fd, "COMMIT");
    }
    auto end3 = std::chrono::high_resolution_clock::now();
    double time3 = std::chrono::duration<double>(end3 - start3).count();
    std::cout << "    Time: " << time3 << " s\n";
    std::cout << "    Throughput: " << (1000.0 / time3) << " txns/sec\n\n";

    exec_cmd(fd, "QUIT");
    close(fd);
    
    std::cout << "Benchmark completed successfully." << std::endl;
    return 0;
}
