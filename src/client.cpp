#ifndef _WIN32_WINNT
#define _WIN32_WINNT 0x0600
#endif
#define WIN32_LEAN_AND_MEAN
#define NOMINMAX
#include <winsock2.h>
#include <ws2tcpip.h>
#include <windows.h>

#include "protocol.h"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <iomanip>
#include <iostream>
#include <mutex>
#include <queue>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

namespace {

struct WsaGuard {
    int rc = -1;
    WsaGuard() {
        WSADATA wsa{};
        rc = ::WSAStartup(MAKEWORD(2, 2), &wsa);
    }
    ~WsaGuard() {
        if (rc == 0) {
            ::WSACleanup();
        }
    }
    WsaGuard(const WsaGuard&) = delete;
    WsaGuard& operator=(const WsaGuard&) = delete;
};

std::string trim(const std::string& s) {
    size_t start = 0;
    while (start < s.size() && (s[start] == ' ' || s[start] == '\t' || s[start] == '\r' || s[start] == '\n')) {
        ++start;
    }
    size_t end = s.size();
    while (end > start && (s[end - 1] == ' ' || s[end - 1] == '\t' || s[end - 1] == '\r' || s[end - 1] == '\n')) {
        --end;
    }
    return s.substr(start, end - start);
}

bool set_socket_timeouts(SOCKET s, DWORD rcv_ms, DWORD snd_ms) {
    int r1 = ::setsockopt(s, SOL_SOCKET, SO_RCVTIMEO, reinterpret_cast<const char*>(&rcv_ms), sizeof(rcv_ms));
    int r2 = ::setsockopt(s, SOL_SOCKET, SO_SNDTIMEO, reinterpret_cast<const char*>(&snd_ms), sizeof(snd_ms));
    return (r1 == 0 && r2 == 0);
}

bool connect_loopback(uint16_t port, SOCKET& out_sock, std::string& err) {
    out_sock = ::socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    if (out_sock == INVALID_SOCKET) {
        err = "socket() failed, WSA error=" + std::to_string(::WSAGetLastError());
        return false;
    }

    // Disable Nagle's algorithm for accurate low-latency PROBE RTT measurements
    BOOL nodelay = TRUE;
    ::setsockopt(out_sock, IPPROTO_TCP, TCP_NODELAY, reinterpret_cast<const char*>(&nodelay), sizeof(nodelay));

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = ::htons(port);
    if (::InetPtonA(AF_INET, "127.0.0.1", &addr.sin_addr) != 1) {
        err = "InetPtonA(127.0.0.1) failed";
        ::closesocket(out_sock);
        out_sock = INVALID_SOCKET;
        return false;
    }

    if (::connect(out_sock, reinterpret_cast<const sockaddr*>(&addr), sizeof(addr)) == SOCKET_ERROR) {
        err = "connect(127.0.0.1:" + std::to_string(port) + ") failed, WSA error=" +
              std::to_string(::WSAGetLastError());
        ::closesocket(out_sock);
        out_sock = INVALID_SOCKET;
        return false;
    }
    return true;
}

bool starts_with(const std::string& s, const char* prefix) {
    size_t n = std::char_traits<char>::length(prefix);
    return s.size() >= n && s.compare(0, n, prefix) == 0;
}

void print_interactive_help() {
    std::cout
        << "Available commands:\n"
        << "  SUB <TEMP|BUILD>                 - subscribe to topic\n"
        << "  UNSUB <TEMP|BUILD>               - unsubscribe from topic\n"
        << "  PUB <event_id> <topic> <value>   - publish event\n"
        << "  PROBE <token>                    - verify TCP + pipe IPC\n"
        << "  STATS                            - show event & subscription counters\n"
        << "  METRICS                          - query broker PID, CPU_US, RAM_KB\n"
        << "  RAW <exact frame>                - send raw frame without client validation (T4)\n"
        << "  QUIT                             - disconnect cleanly\n"
        << "  HELP                             - show this help\n";
}

// ============================================================================
// PART A: Interactive client mode (client.exe --port 50707 --id A)
// ============================================================================
int run_interactive(uint16_t port, const std::string& client_id) {
    if (!eventhub::is_valid_field(client_id)) {
        std::cerr << "[CLIENT] Invalid --id: must be non-empty and contain no ';', CR, LF\n";
        return 1;
    }

    SOCKET sock = INVALID_SOCKET;
    std::string err;
    if (!connect_loopback(port, sock, err)) {
        std::cerr << "[CLIENT " << client_id << "] " << err << "\n";
        return 1;
    }

    const uint32_t pid = static_cast<uint32_t>(::GetCurrentProcessId());
    std::cout << "[CLIENT " << client_id << "] PID=" << pid
              << " connected to 127.0.0.1:" << port << "\n";

    // Handshake: send HELLO with 10s receive timeout
    set_socket_timeouts(sock, 10000, 10000);

    int wsa_err = 0;
    bool eof = false;
    std::string hello_req = "REQ;1;" + client_id + ";HELLO\n";
    if (!eventhub::tcp_send_all(sock, hello_req, wsa_err)) {
        std::cerr << "[CLIENT " << client_id << "] Failed to send HELLO, WSA error=" << wsa_err << "\n";
        ::closesocket(sock);
        return 1;
    }

    eventhub::TcpLineReader reader;
    std::string hello_res;
    if (!reader.recv_line(sock, hello_res, eventhub::MAX_RES_BYTES, wsa_err, eof)) {
        std::cerr << "[CLIENT " << client_id << "] Failed to receive HELLO response ("
                  << (eof ? "EOF" : ("WSA error=" + std::to_string(wsa_err))) << ")\n";
        ::closesocket(sock);
        return 1;
    }

    std::cout << "[RES] " << hello_res << "\n";
    auto hello_fields = eventhub::split_fields(hello_res, ';');
    if (hello_fields.size() < 3 || hello_fields[0] != "RES" || hello_fields[2] != "OK") {
        std::cerr << "[CLIENT " << client_id << "] HELLO rejected by broker: " << hello_res << "\n";
        ::shutdown(sock, SD_BOTH);
        ::closesocket(sock);
        return 1;
    }

    // Idle persistent connection must not time out while waiting for async EVT push
    set_socket_timeouts(sock, 0, 10000);

    std::mutex console_mutex;
    std::mutex resp_mutex;
    std::condition_variable resp_cv;
    std::queue<std::string> responses;
    std::atomic<bool> disconnected{false};
    std::atomic<bool> closing{false};

    // Background reader thread: prints push EVT immediately and dispatches RES via CV
    std::thread reader_thread([&]() {
        std::string line;
        int r_err = 0;
        bool r_eof = false;
        while (reader.recv_line(sock, line, eventhub::MAX_RES_BYTES, r_err, r_eof)) {
            if (line.empty()) {
                continue;
            }
            if (starts_with(line, "EVT;")) {
                std::lock_guard<std::mutex> clk(console_mutex);
                std::cout << "[PUSH] " << line << std::endl;
            } else if (starts_with(line, "RES;")) {
                {
                    std::lock_guard<std::mutex> rlk(resp_mutex);
                    responses.push(line);
                }
                resp_cv.notify_one();
            } else {
                std::lock_guard<std::mutex> clk(console_mutex);
                std::cout << "[SERVER] " << line << std::endl;
            }
        }

        {
            std::lock_guard<std::mutex> rlk(resp_mutex);
            disconnected.store(true);
        }
        resp_cv.notify_all();

        if (!closing.load()) {
            std::lock_guard<std::mutex> clk(console_mutex);
            std::cout << "[DISCONNECTED] Server closed connection";
            if (!r_eof && r_err != 0) {
                std::cout << " (WSA error=" << r_err << ")";
            }
            std::cout << std::endl;
        }
    });

    {
        std::lock_guard<std::mutex> clk(console_mutex);
        std::cout << "Type HELP for commands, QUIT to exit.\n";
    }

    uint64_t next_req_id = 2;
    std::string input_line;

    while (!disconnected.load() && std::getline(std::cin, input_line)) {
        if (disconnected.load()) {
            break;
        }

        std::string trimmed = trim(input_line);
        if (trimmed.empty()) {
            continue;
        }

        std::istringstream iss(trimmed);
        std::string cmd;
        iss >> cmd;

        if (cmd == "HELP" || cmd == "help") {
            std::lock_guard<std::mutex> clk(console_mutex);
            print_interactive_help();
            continue;
        }

        std::string frame;
        bool is_quit = false;
        uint64_t active_req_id = next_req_id;

        if (cmd == "RAW") {
            size_t pos = trimmed.find_first_of(" \t");
            if (pos == std::string::npos) {
                std::lock_guard<std::mutex> clk(console_mutex);
                std::cout << "[USAGE] RAW <raw_protocol_line>\n";
                continue;
            }
            std::string raw_payload = trim(trimmed.substr(pos + 1));
            if (raw_payload.empty()) {
                std::lock_guard<std::mutex> clk(console_mutex);
                std::cout << "[USAGE] RAW <raw_protocol_line>\n";
                continue;
            }
            frame = raw_payload + "\n";
            active_req_id = 0;
        } else if (cmd == "SUB" || cmd == "UNSUB" || cmd == "PROBE") {
            std::vector<std::string> args;
            std::string tok;
            while (iss >> tok) {
                args.push_back(tok);
            }
            std::ostringstream oss;
            oss << "REQ;" << next_req_id << ";" << client_id << ";" << cmd;
            for (const auto& a : args) {
                oss << ";" << a;
            }
            oss << "\n";
            frame = oss.str();
            ++next_req_id;
        } else if (cmd == "PUB") {
            std::string eid, topic;
            iss >> eid >> topic;
            std::string rest;
            std::getline(iss, rest);
            rest = trim(rest);

            std::ostringstream oss;
            oss << "REQ;" << next_req_id << ";" << client_id << ";PUB";
            if (!eid.empty()) oss << ";" << eid;
            if (!topic.empty()) oss << ";" << topic;
            if (!rest.empty()) oss << ";" << rest;
            oss << "\n";
            frame = oss.str();
            ++next_req_id;
        } else if (cmd == "STATS" || cmd == "METRICS" || cmd == "HELLO" || cmd == "QUIT") {
            std::vector<std::string> extra;
            std::string tok;
            while (iss >> tok) {
                extra.push_back(tok);
            }
            std::ostringstream oss;
            oss << "REQ;" << next_req_id << ";" << client_id << ";" << cmd;
            for (const auto& a : extra) {
                oss << ";" << a;
            }
            oss << "\n";
            frame = oss.str();
            if (cmd == "QUIT" && extra.empty()) {
                is_quit = true;
            }
            ++next_req_id;
        } else {
            std::lock_guard<std::mutex> clk(console_mutex);
            std::cout << "[CLIENT] Unknown local command '" << cmd
                      << "'. Type HELP or use RAW <frame> to test unknown ops.\n";
            continue;
        }

        if (cmd != "RAW" && frame.size() > eventhub::MAX_REQ_BYTES) {
            std::lock_guard<std::mutex> clk(console_mutex);
            std::cout << "[CLIENT] Request exceeds MAX_REQ_BYTES (" << eventhub::MAX_REQ_BYTES << ")\n";
            continue;
        }

        if (is_quit) {
            closing.store(true);
        }

        int send_err = 0;
        if (!eventhub::tcp_send_all(sock, frame, send_err)) {
            std::lock_guard<std::mutex> clk(console_mutex);
            std::cerr << "[CLIENT] send failed, WSA error=" << send_err << "\n";
            break;
        }

        // Wait up to 10 seconds for RES (Section 13 requirement)
        std::string res_line;
        bool got_res = false;
        {
            std::unique_lock<std::mutex> rlk(resp_mutex);
            bool woken = resp_cv.wait_for(rlk, std::chrono::seconds(10), [&]() {
                return !responses.empty() || disconnected.load();
            });
            if (woken && !responses.empty()) {
                res_line = std::move(responses.front());
                responses.pop();
                got_res = true;
            }
        }

        if (got_res) {
            std::lock_guard<std::mutex> clk(console_mutex);
            std::cout << "[RES] " << res_line << std::endl;
            if (is_quit) {
                break;
            }
        } else if (disconnected.load()) {
            if (!is_quit) {
                std::lock_guard<std::mutex> clk(console_mutex);
                std::cout << "[CLIENT] Connection closed before response for req " << active_req_id << "\n";
            }
            break;
        } else {
            std::lock_guard<std::mutex> clk(console_mutex);
            std::cout << "[TIMEOUT] Unknown operation result for req " << active_req_id
                      << " (no response within 10s)" << std::endl;
            if (is_quit) {
                break;
            }
        }
    }

    closing.store(true);
    ::shutdown(sock, SD_BOTH);
    if (reader_thread.joinable()) {
        reader_thread.join();
    }
    ::closesocket(sock);
    return 0;
}

// ============================================================================
// PART B: Benchmark mode T7 (client.exe --bench --port 50707 --clients N --requests 50)
// ============================================================================
struct BenchConn {
    SOCKET sock = INVALID_SOCKET;
    eventhub::TcpLineReader reader;
    std::string id;
    uint64_t next_req_id = 1;

    ~BenchConn() {
        close_now();
    }

    void close_now() {
        if (sock != INVALID_SOCKET) {
            ::shutdown(sock, SD_BOTH);
            ::closesocket(sock);
            sock = INVALID_SOCKET;
        }
    }

    bool send_and_recv_res(const std::string& frame, std::string& out_res, int& wsa_err, bool& eof) {
        out_res.clear();
        wsa_err = 0;
        eof = false;
        if (!eventhub::tcp_send_all(sock, frame, wsa_err)) {
            return false;
        }
        std::string line;
        while (reader.recv_line(sock, line, eventhub::MAX_RES_BYTES, wsa_err, eof)) {
            if (starts_with(line, "EVT;")) {
                continue;
            }
            if (starts_with(line, "RES;")) {
                out_res = std::move(line);
                return true;
            }
        }
        return false;
    }

    bool connect_and_hello(uint16_t port, const std::string& cid, std::string& err) {
        id = cid;
        next_req_id = 1;
        if (!connect_loopback(port, sock, err)) {
            return false;
        }
        set_socket_timeouts(sock, 10000, 10000);

        std::string req = "REQ;1;" + id + ";HELLO\n";
        std::string res;
        int wsa_err = 0;
        bool eof = false;
        if (!send_and_recv_res(req, res, wsa_err, eof)) {
            err = "HELLO I/O failed for " + id + " (" +
                  (eof ? "EOF" : ("WSA=" + std::to_string(wsa_err))) + ")";
            close_now();
            return false;
        }
        auto parts = eventhub::split_fields(res, ';');
        if (parts.size() < 3 || parts[0] != "RES" || parts[1] != "1" || parts[2] != "OK") {
            err = "HELLO rejected for " + id + ": " + res;
            close_now();
            return false;
        }
        next_req_id = 2;
        return true;
    }

    void quit_and_close() {
        if (sock == INVALID_SOCKET) {
            return;
        }
        std::string req = "REQ;" + std::to_string(next_req_id++) + ";" + id + ";QUIT\n";
        std::string res;
        int wsa_err = 0;
        bool eof = false;
        set_socket_timeouts(sock, 2000, 2000);
        send_and_recv_res(req, res, wsa_err, eof);
        close_now();
    }
};

struct BrokerMetrics {
    uint32_t pid = 0;
    uint64_t cpu_us = 0;
    uint64_t ram_kb = 0;
};

bool query_broker_metrics(BenchConn& mon, BrokerMetrics& out, std::string& err) {
    uint64_t rid = mon.next_req_id++;
    std::string req = "REQ;" + std::to_string(rid) + ";" + mon.id + ";METRICS\n";
    std::string res;
    int wsa_err = 0;
    bool eof = false;
    if (!mon.send_and_recv_res(req, res, wsa_err, eof)) {
        err = "METRICS I/O failed (" + (eof ? "EOF" : ("WSA=" + std::to_string(wsa_err))) + ")";
        return false;
    }

    auto parts = eventhub::split_fields(res, ';');
    // Expected: RES;<id>;OK;PID=<pid>;CPU_US=<us>;RAM_KB=<kb>
    if (parts.size() != 6 || parts[0] != "RES" || parts[2] != "OK") {
        err = "Unexpected METRICS response: " + res;
        return false;
    }

    try {
        if (!starts_with(parts[3], "PID=") || !starts_with(parts[4], "CPU_US=") ||
            !starts_with(parts[5], "RAM_KB=")) {
            err = "Malformed METRICS fields: " + res;
            return false;
        }
        out.pid = static_cast<uint32_t>(std::stoul(parts[3].substr(4)));
        out.cpu_us = std::stoull(parts[4].substr(7));
        out.ram_kb = std::stoull(parts[5].substr(7));
        return true;
    } catch (...) {
        err = "Failed to parse METRICS numbers: " + res;
        return false;
    }
}

int run_bench(uint16_t port, int num_clients, int num_requests) {
    if (num_clients <= 0 || num_requests <= 0) {
        std::cerr << "[BENCH] --clients and --requests must be positive integers\n";
        return 1;
    }

    std::string err;

    // 1. Dedicated monitor connection BENCH_MON
    BenchConn monitor;
    if (!monitor.connect_and_hello(port, "BENCH_MON", err)) {
        std::cerr << "[BENCH] Monitor failed: " << err << "\n";
        return 1;
    }

    // 2. Open N client connections L1..LN and complete HELLO BEFORE timing starts
    std::vector<std::unique_ptr<BenchConn>> clients;
    clients.reserve(static_cast<size_t>(num_clients));
    for (int k = 1; k <= num_clients; ++k) {
        auto conn = std::make_unique<BenchConn>();
        std::string cid = "L" + std::to_string(k);
        if (!conn->connect_and_hello(port, cid, err)) {
            std::cerr << "[BENCH] Client " << cid << " failed: " << err << "\n";
            for (auto& c : clients) c->quit_and_close();
            monitor.quit_and_close();
            return 1;
        }
        clients.push_back(std::move(conn));
    }

    // 3. Query initial broker METRICS (cpu_start_us)
    BrokerMetrics m_start{};
    if (!query_broker_metrics(monitor, m_start, err)) {
        std::cerr << "[BENCH] Initial METRICS failed: " << err << "\n";
        for (auto& c : clients) c->quit_and_close();
        monitor.quit_and_close();
        return 1;
    }

    // 4. Start barrier so all N threads launch simultaneously
    std::mutex barrier_mutex;
    std::condition_variable ready_cv;
    std::condition_variable start_cv;
    int ready_count = 0;
    bool go = false;

    struct WorkerStats {
        uint64_t ok_count = 0;
        uint64_t err_count = 0;
        double rtt_sum_ms = 0.0;
    };
    std::vector<WorkerStats> stats(static_cast<size_t>(num_clients));
    std::vector<std::thread> workers;
    workers.reserve(static_cast<size_t>(num_clients));

    for (int idx = 0; idx < num_clients; ++idx) {
        workers.emplace_back([&, idx]() {
            BenchConn& conn = *clients[static_cast<size_t>(idx)];
            WorkerStats& ws = stats[static_cast<size_t>(idx)];

            {
                std::unique_lock<std::mutex> lk(barrier_mutex);
                ++ready_count;
                if (ready_count == num_clients) {
                    ready_cv.notify_one();
                }
                start_cv.wait(lk, [&]() { return go; });
            }

            for (int i = 1; i <= num_requests; ++i) {
                uint64_t rid = conn.next_req_id++;
                std::string token = conn.id + "_" + std::to_string(i);
                std::string req = "REQ;" + std::to_string(rid) + ";" + conn.id +
                                  ";PROBE;" + token + "\n";

                auto r0 = std::chrono::steady_clock::now();
                std::string res;
                int wsa_err = 0;
                bool eof = false;
                bool io_ok = conn.send_and_recv_res(req, res, wsa_err, eof);
                auto r1 = std::chrono::steady_clock::now();

                if (!io_ok) {
                    // Socket broken or timed out: count this and remaining requests as errors
                    ws.err_count += static_cast<uint64_t>(num_requests - i + 1);
                    break;
                }

                auto parts = eventhub::split_fields(res, ';');
                if (parts.size() == 4 && parts[0] == "RES" &&
                    parts[1] == std::to_string(rid) && parts[2] == "OK" && parts[3] == token) {
                    ws.ok_count++;
                    ws.rtt_sum_ms += std::chrono::duration<double, std::milli>(r1 - r0).count();
                } else {
                    ws.err_count++;
                }
            }
        });
    }

    {
        std::unique_lock<std::mutex> lk(barrier_mutex);
        ready_cv.wait(lk, [&]() { return ready_count == num_clients; });
    }

    auto t_start = std::chrono::steady_clock::now();
    {
        std::lock_guard<std::mutex> lk(barrier_mutex);
        go = true;
    }
    start_cv.notify_all();

    for (auto& t : workers) {
        if (t.joinable()) {
            t.join();
        }
    }
    auto t_end = std::chrono::steady_clock::now();

    // 5. Query final broker METRICS BEFORE disconnecting L1..LN (Section 14.5 requirement)
    BrokerMetrics m_end{};
    bool metrics_end_ok = query_broker_metrics(monitor, m_end, err);
    if (!metrics_end_ok) {
        std::cerr << "[BENCH] Final METRICS failed: " << err << "\n";
    }

    // 6. Cleanly disconnect L1..LN and BENCH_MON
    for (auto& c : clients) {
        c->quit_and_close();
    }
    monitor.quit_and_close();

    // 7. Aggregate & print Table 19 metrics
    uint64_t total_S = 0;
    uint64_t total_E = 0;
    double total_rtt_ms = 0.0;
    for (const auto& ws : stats) {
        total_S += ws.ok_count;
        total_E += ws.err_count;
        total_rtt_ms += ws.rtt_sum_ms;
    }

    const uint64_t expected_total = static_cast<uint64_t>(num_clients) * static_cast<uint64_t>(num_requests);
    const double T_sec = std::chrono::duration<double>(t_end - t_start).count();
    const double avg_rtt_ms = (total_S > 0) ? (total_rtt_ms / static_cast<double>(total_S)) : 0.0;
    const double throughput = (T_sec > 0.0) ? (static_cast<double>(total_S) / T_sec) : 0.0;
    const double cpu_ms = (metrics_end_ok && m_end.cpu_us >= m_start.cpu_us)
                              ? static_cast<double>(m_end.cpu_us - m_start.cpu_us) / 1000.0
                              : 0.0;
    const double cpu_pct = (T_sec > 0.0) ? (100.0 * (cpu_ms / 1000.0) / T_sec) : 0.0;
    const uint64_t ram_kb = metrics_end_ok ? m_end.ram_kb : 0;

    std::cout << "\n=== T7 Benchmark Results (EventHub, PROBE via TCP + Pipe) ===\n";
    std::cout << "Broker PID   : " << m_start.pid << "\n";
    std::cout << "Clients (N)  : " << num_clients << " x " << num_requests
              << " requests (expected=" << expected_total << ")\n";
    std::cout << "Invariant    : S + E = " << (total_S + total_E)
              << " (" << ((total_S + total_E == expected_total) ? "OK" : "MISMATCH") << ")\n";
    std::cout << std::fixed << std::setprecision(4);
    std::cout << "S / E        : " << total_S << " / " << total_E << "\n";
    std::cout << "T (s)        : " << T_sec << "\n";
    std::cout << std::setprecision(3);
    std::cout << "RTT avg (ms) : " << avg_rtt_ms << "\n";
    std::cout << std::setprecision(2);
    std::cout << "S/T (req/s)  : " << throughput << "\n";
    std::cout << std::setprecision(3);
    std::cout << "CPU (ms)     : " << cpu_ms << " (CPU% = " << std::setprecision(2) << cpu_pct << "%)\n";
    std::cout << "RAM (KB)     : " << ram_kb << "\n\n";

    std::cout << "Table 19 row:\n";
    std::cout << std::left
              << std::setw(4)  << "N"
              << std::setw(12) << "S/E"
              << std::setw(11) << "T, s"
              << std::setw(14) << "RTT avg, ms"
              << std::setw(14) << "S/T, req/s"
              << std::setw(12) << "CPU, ms"
              << "RAM, KB\n";
    std::cout << std::string(76, '-') << "\n";
    std::cout << std::left
              << std::setw(4)  << num_clients
              << std::setw(12) << (std::to_string(total_S) + "/" + std::to_string(total_E))
              << std::setw(11) << std::fixed << std::setprecision(4) << T_sec
              << std::setw(14) << std::setprecision(3) << avg_rtt_ms
              << std::setw(14) << std::setprecision(2) << throughput
              << std::setw(12) << std::setprecision(3) << cpu_ms
              << ram_kb << "\n";

    return (total_E == 0 && metrics_end_ok) ? 0 : 1;
}

void print_usage(const char* prog) {
    std::cout
        << "Usage:\n"
        << "  " << prog << " --port <PORT> --id <CLIENT_ID>\n"
        << "  " << prog << " --bench [--port <PORT>] [--clients <N>] [--requests <R>]\n";
}

}  // namespace

int main(int argc, char* argv[]) {
    SetConsoleOutputCP(CP_UTF8);

    uint16_t port = eventhub::DEFAULT_PORT;
    std::string client_id;
    bool bench_mode = false;
    int bench_clients = 1;
    int bench_requests = 50;

    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if (arg == "--bench") {
            bench_mode = true;
        } else if (arg == "--port" && i + 1 < argc) {
            try {
                unsigned long p = std::stoul(argv[++i]);
                if (p == 0 || p > 65535) {
                    std::cerr << "[CLIENT] Invalid port: " << p << "\n";
                    return 1;
                }
                port = static_cast<uint16_t>(p);
            } catch (...) {
                std::cerr << "[CLIENT] Invalid --port argument\n";
                return 1;
            }
        } else if (arg == "--id" && i + 1 < argc) {
            client_id = argv[++i];
        } else if (arg == "--clients" && i + 1 < argc) {
            try {
                bench_clients = std::stoi(argv[++i]);
            } catch (...) {
                std::cerr << "[CLIENT] Invalid --clients argument\n";
                return 1;
            }
        } else if (arg == "--requests" && i + 1 < argc) {
            try {
                bench_requests = std::stoi(argv[++i]);
            } catch (...) {
                std::cerr << "[CLIENT] Invalid --requests argument\n";
                return 1;
            }
        } else if (arg == "--help" || arg == "-h") {
            print_usage(argv[0]);
            return 0;
        } else {
            std::cerr << "[CLIENT] Unknown or incomplete argument: " << arg << "\n";
            print_usage(argv[0]);
            return 1;
        }
    }

    WsaGuard wsa;
    if (wsa.rc != 0) {
        std::cerr << "[CLIENT] WSAStartup failed, code=" << wsa.rc << "\n";
        return 1;
    }

    if (bench_mode) {
        return run_bench(port, bench_clients, bench_requests);
    }

    if (client_id.empty()) {
        std::cerr << "[CLIENT] Missing --id <CLIENT_ID> (or pass --bench)\n";
        print_usage(argv[0]);
        return 1;
    }

    return run_interactive(port, client_id);
}