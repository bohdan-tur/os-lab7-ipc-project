#define WIN32_LEAN_AND_MEAN
#define NOMINMAX
#include <winsock2.h>
#include <ws2tcpip.h>
#include <windows.h>
#include <psapi.h>

#include "protocol.h"

#include <atomic>
#include <cstdint>
#include <iostream>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace {

    std::atomic<bool> g_shutdown{ false };
    std::mutex g_listen_mutex;
    SOCKET g_listen_sock = INVALID_SOCKET;

    BOOL WINAPI console_ctrl_handler(DWORD ctrl_type) {
        if (ctrl_type == CTRL_C_EVENT || ctrl_type == CTRL_BREAK_EVENT ||
            ctrl_type == CTRL_CLOSE_EVENT) {
            g_shutdown.store(true);
            std::lock_guard<std::mutex> lk(g_listen_mutex);
            if (g_listen_sock != INVALID_SOCKET) {
                ::closesocket(g_listen_sock);
                g_listen_sock = INVALID_SOCKET;
            }
            return TRUE;
        }
        return FALSE;
    }

    std::wstring utf8_to_wide(const std::string& s) {
        if (s.empty()) {
            return {};
        }
        int len = ::MultiByteToWideChar(CP_UTF8, 0, s.c_str(), static_cast<int>(s.size()), nullptr, 0);
        if (len <= 0) {
            len = ::MultiByteToWideChar(CP_ACP, 0, s.c_str(), static_cast<int>(s.size()), nullptr, 0);
            if (len <= 0) {
                return {};
            }
            std::wstring ws(static_cast<size_t>(len), L'\0');
            ::MultiByteToWideChar(CP_ACP, 0, s.c_str(), static_cast<int>(s.size()), ws.data(), len);
            return ws;
        }
        std::wstring ws(static_cast<size_t>(len), L'\0');
        ::MultiByteToWideChar(CP_UTF8, 0, s.c_str(), static_cast<int>(s.size()), ws.data(), len);
        return ws;
    }

    std::string derive_archive_log_path(const std::string& broker_log_path) {
        size_t pos = broker_log_path.find_last_of("\\/");
        if (pos == std::string::npos) {
            return "journal_archive.csv";
        }
        return broker_log_path.substr(0, pos + 1) + "journal_archive.csv";
    }

    bool is_positive_integer(const std::string& s) {
        if (s.empty() || s.size() > 18) {
            return false;
        }
        bool all_zero = true;
        for (char c : s) {
            if (c < '0' || c > '9') {
                return false;
            }
            if (c != '0') {
                all_zero = false;
            }
        }
        return !all_zero;
    }

    uint64_t filetime_to_u64(const FILETIME& ft) {
        return (static_cast<uint64_t>(ft.dwHighDateTime) << 32) |
            static_cast<uint64_t>(ft.dwLowDateTime);
    }

    struct ClientSession {
        SOCKET sock = INVALID_SOCKET;
        std::mutex send_mutex;
        std::string client_id;
        bool greeted = false;
        std::atomic<bool> alive{ true };

        explicit ClientSession(SOCKET s) : sock(s) {}

        bool send_frame(const std::string& frame, int& wsa_err) {
            wsa_err = 0;
            if (frame.size() > eventhub::MAX_RES_BYTES) {
                wsa_err = WSAEMSGSIZE;
                return false;
            }
            std::lock_guard<std::mutex> lk(send_mutex);
            if (sock == INVALID_SOCKET) {
                wsa_err = WSAENOTSOCK;
                return false;
            }
            return eventhub::tcp_send_all(sock, frame, wsa_err);
        }

        void close_socket() {
            std::lock_guard<std::mutex> lk(send_mutex);
            if (sock != INVALID_SOCKET) {
                ::shutdown(sock, SD_BOTH);
                ::closesocket(sock);
                sock = INVALID_SOCKET;
            }
            alive.store(false);
        }
    };

    class Broker {
    public:
        explicit Broker(uint32_t pid) : pid_(pid) {}

        ~Broker() {
            shutdown_all();
        }

        bool open_log(const std::string& path_utf8) {
            std::wstring wpath = utf8_to_wide(path_utf8);
            h_log_ = ::CreateFileW(
                wpath.c_str(),
                GENERIC_WRITE,
                FILE_SHARE_READ,
                nullptr,
                CREATE_ALWAYS,
                FILE_ATTRIBUTE_NORMAL,
                nullptr);
            if (h_log_ == INVALID_HANDLE_VALUE) {
                std::cerr << "[BROKER] Failed to create log file '" << path_utf8
                    << "', Win32 error=" << ::GetLastError() << "\n";
                return false;
            }
            DWORD err = ERROR_SUCCESS;
            if (!eventhub::pipe_write_all(h_log_, eventhub::JOURNAL_CSV_HEADER, err) ||
                !::FlushFileBuffers(h_log_)) {
                std::cerr << "[BROKER] Failed to write header to log file, Win32 error="
                    << (err != ERROR_SUCCESS ? err : ::GetLastError()) << "\n";
                ::CloseHandle(h_log_);
                h_log_ = INVALID_HANDLE_VALUE;
                return false;
            }
            return true;
        }

        void write_log(
            const std::string& client_id,
            const std::string& req_or_evt,
            const std::string& op,
            const std::string& result) {
            std::lock_guard<std::mutex> lk(log_mutex_);
            if (h_log_ == INVALID_HANDLE_VALUE) {
                return;
            }
            std::string row = eventhub::format_journal_row(
                eventhub::now_epoch_ms(), pid_, "BROKER", client_id, req_or_evt, op, result);
            DWORD err = ERROR_SUCCESS;
            if (eventhub::pipe_write_all(h_log_, row, err)) {
                ::FlushFileBuffers(h_log_);
            }
        }

        // Must be called BEFORE creating TCP sockets so archive.exe does not inherit any socket
        bool start_archive(
            const std::string& helper_path,
            const std::string& events_path,
            const std::string& archive_log_path) {
            SECURITY_ATTRIBUTES sa{};
            sa.nLength = sizeof(sa);
            sa.lpSecurityDescriptor = nullptr;
            sa.bInheritHandle = TRUE;

            HANDLE child_in = nullptr;
            HANDLE parent_out = nullptr;
            HANDLE parent_in = nullptr;
            HANDLE child_out = nullptr;

            if (!::CreatePipe(&child_in, &parent_out, &sa, 0)) {
                std::cerr << "[BROKER] CreatePipe(command) failed, err=" << ::GetLastError() << "\n";
                return false;
            }
            if (!::CreatePipe(&parent_in, &child_out, &sa, 0)) {
                std::cerr << "[BROKER] CreatePipe(reply) failed, err=" << ::GetLastError() << "\n";
                ::CloseHandle(child_in);
                ::CloseHandle(parent_out);
                return false;
            }

            // Prevent parent ends from being inherited by archive.exe
            if (!::SetHandleInformation(parent_out, HANDLE_FLAG_INHERIT, 0) ||
                !::SetHandleInformation(parent_in, HANDLE_FLAG_INHERIT, 0)) {
                std::cerr << "[BROKER] SetHandleInformation failed, err=" << ::GetLastError() << "\n";
                ::CloseHandle(child_in);
                ::CloseHandle(parent_out);
                ::CloseHandle(parent_in);
                ::CloseHandle(child_out);
                return false;
            }

            STARTUPINFOW si{};
            si.cb = sizeof(si);
            si.dwFlags = STARTF_USESTDHANDLES;
            si.hStdInput = child_in;
            si.hStdOutput = child_out;
            si.hStdError = ::GetStdHandle(STD_ERROR_HANDLE);

            PROCESS_INFORMATION pi{};
            std::wstring cmd_line = L"\"" + utf8_to_wide(helper_path) + L"\" --events \"" +
                utf8_to_wide(events_path) + L"\" --log \"" +
                utf8_to_wide(archive_log_path) + L"\"";

            std::vector<wchar_t> cmd_buf(cmd_line.begin(), cmd_line.end());
            cmd_buf.push_back(L'\0');

            BOOL ok = ::CreateProcessW(
                nullptr,
                cmd_buf.data(),
                nullptr,
                nullptr,
                TRUE,  // inherit child_in, child_out, stderr
                0,
                nullptr,
                nullptr,
                &si,
                &pi);

            // Close parent's copies of child pipe ends immediately so EOF works properly
            ::CloseHandle(child_in);
            ::CloseHandle(child_out);

            if (!ok) {
                std::cerr << "[BROKER] CreateProcessW('" << helper_path
                    << "') failed, Win32 error=" << ::GetLastError() << "\n";
                ::CloseHandle(parent_out);
                ::CloseHandle(parent_in);
                return false;
            }

            ::CloseHandle(pi.hThread);
            h_archive_proc_ = pi.hProcess;
            archive_pid_ = static_cast<uint32_t>(pi.dwProcessId);
            h_archive_write_ = parent_out;
            h_archive_read_ = parent_in;
            archive_alive_ = true;

            write_log("-", "-", "START_ARCHIVE:" + std::to_string(archive_pid_), "OK");
            return true;
        }

        uint32_t archive_pid() const { return archive_pid_; }

        void register_raw_session(const std::shared_ptr<ClientSession>& session) {
            std::lock_guard<std::mutex> lk(state_mutex_);
            all_sessions_.insert(session);
        }

        void close_all_clients() {
            std::vector<std::shared_ptr<ClientSession>> copy;
            {
                std::lock_guard<std::mutex> lk(state_mutex_);
                copy.assign(all_sessions_.begin(), all_sessions_.end());
            }
            for (const auto& s : copy) {
                s->close_socket();
            }
        }

        void handle_client(std::shared_ptr<ClientSession> session) {
            // Protect against slow subscribers (2 seconds send timeout)
            DWORD send_timeout_ms = 2000;
            ::setsockopt(
                session->sock,
                SOL_SOCKET,
                SO_SNDTIMEO,
                reinterpret_cast<const char*>(&send_timeout_ms),
                sizeof(send_timeout_ms));

            SOCKET raw_sock = session->sock;
            eventhub::TcpLineReader reader;
            std::string line;
            int wsa_err = 0;
            bool eof = false;
            bool quit_received = false;

            while (!g_shutdown.load() && session->alive.load()) {
                if (!reader.recv_line(raw_sock, line, eventhub::MAX_REQ_BYTES, wsa_err, eof)) {
                    if (wsa_err == WSAEMSGSIZE) {
                        int serr = 0;
                        session->send_frame("RES;0;ERR;BAD_REQUEST\n", serr);
                        write_log(
                            session->greeted ? session->client_id : "-",
                            "0",
                            "FRAME_TOO_LONG",
                            "ERR_BAD_REQUEST");
                    }
                    else if (!quit_received && !g_shutdown.load()) {
                        std::string cid = session->greeted ? session->client_id : "-";
                        write_log(
                            cid,
                            "-",
                            eof ? "DISCONNECT_EOF" : ("DISCONNECT_ERR:" + std::to_string(wsa_err)),
                            "DISCONNECT_ABRUPT");
                    }
                    break;
                }

                if (line.empty()) {
                    continue;
                }

                if (!process_request(session, line, quit_received)) {
                    break;
                }
                if (quit_received) {
                    break;
                }
            }

            cleanup_session(session);
        }

        void shutdown_all() {
            close_all_clients();

            {
                std::lock_guard<std::mutex> lk(archive_mutex_);
                if (archive_alive_ && h_archive_write_ != INVALID_HANDLE_VALUE) {
                    DWORD err = ERROR_SUCCESS;
                    eventhub::pipe_write_all(h_archive_write_, "END\n", err);
                }
                if (h_archive_write_ != INVALID_HANDLE_VALUE) {
                    ::CloseHandle(h_archive_write_);
                    h_archive_write_ = INVALID_HANDLE_VALUE;
                }
                if (h_archive_read_ != INVALID_HANDLE_VALUE) {
                    ::CloseHandle(h_archive_read_);
                    h_archive_read_ = INVALID_HANDLE_VALUE;
                }
                archive_alive_ = false;
            }

            if (h_archive_proc_ != nullptr) {
                ::WaitForSingleObject(h_archive_proc_, 3000);
                ::CloseHandle(h_archive_proc_);
                h_archive_proc_ = nullptr;
            }

            {
                std::lock_guard<std::mutex> lk(log_mutex_);
                if (h_log_ != INVALID_HANDLE_VALUE) {
                    ::FlushFileBuffers(h_log_);
                    ::CloseHandle(h_log_);
                    h_log_ = INVALID_HANDLE_VALUE;
                }
            }
        }

    private:
        bool archive_exchange(const std::string& request_line, std::string& reply_line) {
            std::lock_guard<std::mutex> lk(archive_mutex_);
            if (!archive_alive_ || h_archive_write_ == INVALID_HANDLE_VALUE ||
                h_archive_read_ == INVALID_HANDLE_VALUE) {
                return false;
            }

            DWORD err = ERROR_SUCCESS;
            if (!eventhub::pipe_write_all(h_archive_write_, request_line, err)) {
                mark_archive_dead_locked("WRITE_ERR:" + std::to_string(err));
                return false;
            }

            bool eof = false;
            if (!archive_reader_.read_line(
                h_archive_read_, reply_line, eventhub::MAX_PIPE_LINE_BYTES, err, eof)) {
                std::string reason = eof ? "EOF_BROKEN_PIPE" : ("READ_ERR:" + std::to_string(err));
                mark_archive_dead_locked(reason);
                return false;
            }

            return true;
        }

        void mark_archive_dead_locked(const std::string& reason) {
            if (archive_alive_) {
                archive_alive_ = false;
                std::cerr << "[BROKER] Archive process connection lost (" << reason << ")\n";
                write_log("-", "-", "HELPER_DIED:" + reason, "ERR_HELPER_ERROR");
            }
            if (h_archive_write_ != INVALID_HANDLE_VALUE) {
                ::CloseHandle(h_archive_write_);
                h_archive_write_ = INVALID_HANDLE_VALUE;
            }
            if (h_archive_read_ != INVALID_HANDLE_VALUE) {
                ::CloseHandle(h_archive_read_);
                h_archive_read_ = INVALID_HANDLE_VALUE;
            }
        }

        void cleanup_session(const std::shared_ptr<ClientSession>& session) {
            {
                std::lock_guard<std::mutex> lk(state_mutex_);
                if (session->greeted) {
                    auto it = active_clients_.find(session->client_id);
                    if (it != active_clients_.end() && it->second == session) {
                        active_clients_.erase(it);
                    }
                    for (auto& kv : subscriptions_) {
                        kv.second.erase(session);
                    }
                }
                all_sessions_.erase(session);
            }
            session->close_socket();
        }

        bool send_res(
            const std::shared_ptr<ClientSession>& session,
            const std::string& req_id,
            const std::string& payload) {
            int serr = 0;
            return session->send_frame("RES;" + req_id + ";" + payload + "\n", serr);
        }

        bool process_request(
            const std::shared_ptr<ClientSession>& session,
            const std::string& line,
            bool& quit_received) {
            std::vector<std::string> fields = eventhub::split_fields(line, ';');
            std::string safe_req_id =
                (fields.size() >= 2 && is_positive_integer(fields[1])) ? fields[1] : "0";
            std::string log_cid = session->greeted ? session->client_id : "-";

            if (fields.size() < 4 || fields[0] != "REQ" || !is_positive_integer(fields[1]) ||
                !eventhub::is_valid_field(fields[2]) || !eventhub::is_valid_field(fields[3])) {
                write_log(log_cid, safe_req_id, "MALFORMED_REQ", "ERR_BAD_REQUEST");
                return send_res(session, safe_req_id, "ERR;BAD_REQUEST");
            }

            const std::string& req_id = fields[1];
            const std::string& cid = fields[2];
            const std::string& op = fields[3];

            // Before HELLO, only HELLO is permitted
            if (!session->greeted) {
                if (op != "HELLO") {
                    write_log(cid, req_id, op, "ERR_BAD_STATE");
                    return send_res(session, req_id, "ERR;BAD_STATE");
                }
                if (fields.size() != 4) {
                    write_log(cid, req_id, "HELLO", "ERR_BAD_REQUEST");
                    return send_res(session, req_id, "ERR;BAD_REQUEST");
                }
                bool duplicate = false;
                {
                    std::lock_guard<std::mutex> lk(state_mutex_);
                    if (active_clients_.find(cid) != active_clients_.end()) {
                        duplicate = true;
                    }
                    else {
                        session->client_id = cid;
                        session->greeted = true;
                        active_clients_[cid] = session;
                    }
                }
                if (duplicate) {
                    write_log(cid, req_id, "HELLO", "ERR_DUPLICATE");
                    return send_res(session, req_id, "ERR;DUPLICATE");
                }
                write_log(cid, req_id, "HELLO", "OK");
                return send_res(session, req_id, "OK;WELCOME;" + cid);
            }

            // After HELLO, client_id in REQ must match registered session client_id
            if (cid != session->client_id) {
                write_log(session->client_id, req_id, op, "ERR_BAD_REQUEST");
                return send_res(session, req_id, "ERR;BAD_REQUEST");
            }

            if (op == "HELLO") {
                write_log(cid, req_id, "HELLO", "ERR_BAD_STATE");
                return send_res(session, req_id, "ERR;BAD_STATE");
            }

            if (op == "QUIT") {
                if (fields.size() != 4) {
                    write_log(cid, req_id, "QUIT", "ERR_BAD_REQUEST");
                    return send_res(session, req_id, "ERR;BAD_REQUEST");
                }
                quit_received = true;
                write_log(cid, req_id, "QUIT", "OK");
                send_res(session, req_id, "OK;BYE");
                return true;
            }

            if (op == "PROBE") {
                if (fields.size() != 5 || !eventhub::is_valid_field(fields[4])) {
                    write_log(cid, req_id, "PROBE", "ERR_BAD_REQUEST");
                    return send_res(session, req_id, "ERR;BAD_REQUEST");
                }
                const std::string& token = fields[4];
                std::string reply;
                if (!archive_exchange("PROBE;" + token + "\n", reply) ||
                    reply != ("ACK;PROBE;" + token)) {
                    write_log(cid, req_id, "PROBE:" + token, "ERR_HELPER_ERROR");
                    return send_res(session, req_id, "ERR;HELPER_ERROR");
                }
                write_log(cid, req_id, "PROBE:" + token, "OK");
                return send_res(session, req_id, "OK;" + token);
            }

            if (op == "SUB") {
                if (fields.size() != 5 || !eventhub::is_valid_topic(fields[4])) {
                    write_log(cid, req_id, "SUB", "ERR_BAD_REQUEST");
                    return send_res(session, req_id, "ERR;BAD_REQUEST");
                }
                const std::string& topic = fields[4];
                {
                    std::lock_guard<std::mutex> lk(state_mutex_);
                    subscriptions_[topic].insert(session);
                }
                write_log(cid, req_id, "SUB:" + topic, "OK");
                return send_res(session, req_id, "OK;SUBSCRIBED;" + topic);
            }

            if (op == "UNSUB") {
                if (fields.size() != 5 || !eventhub::is_valid_topic(fields[4])) {
                    write_log(cid, req_id, "UNSUB", "ERR_BAD_REQUEST");
                    return send_res(session, req_id, "ERR;BAD_REQUEST");
                }
                const std::string& topic = fields[4];
                {
                    std::lock_guard<std::mutex> lk(state_mutex_);
                    auto it = subscriptions_.find(topic);
                    if (it != subscriptions_.end()) {
                        it->second.erase(session);
                    }
                }
                write_log(cid, req_id, "UNSUB:" + topic, "OK");
                return send_res(session, req_id, "OK;UNSUBSCRIBED;" + topic);
            }

            if (op == "PUB") {
                if (fields.size() != 7 || !eventhub::is_valid_field(fields[4]) ||
                    !eventhub::is_valid_topic(fields[5]) || !eventhub::is_valid_field(fields[6])) {
                    write_log(cid, req_id, "PUB", "ERR_BAD_REQUEST");
                    return send_res(session, req_id, "ERR;BAD_REQUEST");
                }
                const std::string& event_id = fields[4];
                const std::string& topic = fields[5];
                const std::string& value = fields[6];

                // Step 1: Reserve event_id under state_mutex (do NOT hold lock during pipe I/O)
                {
                    std::lock_guard<std::mutex> lk(state_mutex_);
                    if (seen_events_.count(event_id) || inflight_events_.count(event_id)) {
                        write_log(cid, req_id, "PUB:" + event_id, "ERR_DUPLICATE");
                        return send_res(session, req_id, "ERR;DUPLICATE");
                    }
                    inflight_events_.insert(event_id);
                }

                // Step 2: Persist event in archive.exe via pipe and wait for ACK
                std::string archive_req =
                    "SAVE;" + event_id + ";" + topic + ";" + value + ";" + cid + "\n";
                std::string reply;
                bool ok = archive_exchange(archive_req, reply);

                // Step 3: Commit state and snapshot subscriber list under state_mutex
                std::vector<std::shared_ptr<ClientSession>> targets;
                std::string err_code;
                {
                    std::lock_guard<std::mutex> lk(state_mutex_);
                    inflight_events_.erase(event_id);

                    if (ok && reply == ("ACK;SAVE;" + event_id)) {
                        seen_events_.insert(event_id);
                        event_counts_[topic]++;
                        auto it = subscriptions_.find(topic);
                        if (it != subscriptions_.end()) {
                            targets.assign(it->second.begin(), it->second.end());
                        }
                    }
                    else if (ok && reply == ("ERR;SAVE;" + event_id + ";DUPLICATE")) {
                        err_code = "DUPLICATE";
                    }
                    else {
                        err_code = "HELPER_ERROR";
                    }
                }

                if (!err_code.empty()) {
                    write_log(cid, req_id, "PUB:" + event_id, "ERR_" + err_code);
                    return send_res(session, req_id, "ERR;" + err_code);
                }

                // Step 4: Push EVT to active subscribers (outside state_mutex)
                std::string evt_frame = "EVT;EVENT;" + event_id + ";" + topic + ";" + value + "\n";
                for (const auto& target : targets) {
                    int serr = 0;
                    if (target->send_frame(evt_frame, serr)) {
                        write_log(target->client_id, "EVT", "DELIVER:" + event_id, "OK");
                    }
                    else {
                        write_log(
                            target->client_id,
                            "EVT",
                            "SLOW_OR_DEAD_DISCONNECT:" + std::to_string(serr),
                            "DISCONNECTED");
                        cleanup_session(target);
                    }
                }

                // Step 5: Confirm publication to publisher after EVT push
                write_log(cid, req_id, "PUB:" + event_id, "OK");
                return send_res(session, req_id, "OK;PUBLISHED;" + event_id);
            }

            if (op == "STATS") {
                if (fields.size() != 4) {
                    write_log(cid, req_id, "STATS", "ERR_BAD_REQUEST");
                    return send_res(session, req_id, "ERR;BAD_REQUEST");
                }
                uint64_t cnt_temp = 0;
                uint64_t cnt_build = 0;
                size_t subs_temp = 0;
                size_t subs_build = 0;
                {
                    std::lock_guard<std::mutex> lk(state_mutex_);
                    cnt_temp = event_counts_["TEMP"];
                    cnt_build = event_counts_["BUILD"];
                    subs_temp = subscriptions_["TEMP"].size();
                    subs_build = subscriptions_["BUILD"].size();
                }
                write_log(cid, req_id, "STATS", "OK");
                return send_res(
                    session,
                    req_id,
                    "OK;TEMP=" + std::to_string(cnt_temp) +
                    ";BUILD=" + std::to_string(cnt_build) +
                    ";SUBS_TEMP=" + std::to_string(subs_temp) +
                    ";SUBS_BUILD=" + std::to_string(subs_build));
            }

            if (op == "METRICS") {
                if (fields.size() != 4) {
                    write_log(cid, req_id, "METRICS", "ERR_BAD_REQUEST");
                    return send_res(session, req_id, "ERR;BAD_REQUEST");
                }
                FILETIME ct{}, et{}, kt{}, ut{};
                uint64_t cpu_us = 0;
                if (::GetProcessTimes(::GetCurrentProcess(), &ct, &et, &kt, &ut)) {
                    cpu_us = (filetime_to_u64(kt) + filetime_to_u64(ut)) / 10ULL;
                }
                PROCESS_MEMORY_COUNTERS_EX pmc{};
                pmc.cb = sizeof(pmc);
                uint64_t ram_kb = 0;
                if (::GetProcessMemoryInfo(
                    ::GetCurrentProcess(),
                    reinterpret_cast<PROCESS_MEMORY_COUNTERS*>(&pmc),
                    sizeof(pmc))) {
                    ram_kb = static_cast<uint64_t>(pmc.WorkingSetSize) / 1024ULL;
                }
                write_log(cid, req_id, "METRICS", "OK");
                return send_res(
                    session,
                    req_id,
                    "OK;PID=" + std::to_string(pid_) +
                    ";CPU_US=" + std::to_string(cpu_us) +
                    ";RAM_KB=" + std::to_string(ram_kb));
            }

            write_log(cid, req_id, op, "ERR_UNKNOWN_OP");
            return send_res(session, req_id, "ERR;UNKNOWN_OP");
        }

        uint32_t pid_ = 0;
        uint32_t archive_pid_ = 0;

        HANDLE h_log_ = INVALID_HANDLE_VALUE;
        std::mutex log_mutex_;

        HANDLE h_archive_proc_ = nullptr;
        HANDLE h_archive_write_ = INVALID_HANDLE_VALUE;
        HANDLE h_archive_read_ = INVALID_HANDLE_VALUE;
        eventhub::PipeLineReader archive_reader_;
        bool archive_alive_ = false;
        std::mutex archive_mutex_;

        std::mutex state_mutex_;
        std::set<std::shared_ptr<ClientSession>> all_sessions_;
        std::unordered_map<std::string, std::shared_ptr<ClientSession>> active_clients_;
        std::unordered_map<std::string, std::set<std::shared_ptr<ClientSession>>> subscriptions_;
        std::unordered_set<std::string> seen_events_;
        std::unordered_set<std::string> inflight_events_;
        std::unordered_map<std::string, uint64_t> event_counts_;
    };

}  // namespace

int main(int argc, char* argv[]) {
    uint16_t port = eventhub::DEFAULT_PORT;
    std::string helper_path = "out\\archive.exe";
    std::string events_path = "out\\events.csv";
    std::string log_path = "out\\journal_broker.csv";
    std::string archive_log_path;

    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if (arg == "--port" && i + 1 < argc) {
            try {
                unsigned long p = std::stoul(argv[++i]);
                if (p == 0 || p > 65535) {
                    std::cerr << "[BROKER] Invalid port: " << p << "\n";
                    return 1;
                }
                port = static_cast<uint16_t>(p);
            }
            catch (...) {
                std::cerr << "[BROKER] Invalid --port argument\n";
                return 1;
            }
        }
        else if (arg == "--helper" && i + 1 < argc) {
            helper_path = argv[++i];
        }
        else if (arg == "--events" && i + 1 < argc) {
            events_path = argv[++i];
        }
        else if (arg == "--log" && i + 1 < argc) {
            log_path = argv[++i];
        }
        else if (arg == "--archive-log" && i + 1 < argc) {
            archive_log_path = argv[++i];
        }
        else {
            std::cerr << "[BROKER] Unknown or incomplete argument: " << arg << "\n";
            return 1;
        }
    }

    if (archive_log_path.empty()) {
        archive_log_path = derive_archive_log_path(log_path);
    }

    ::SetConsoleCtrlHandler(console_ctrl_handler, TRUE);

    const uint32_t broker_pid = static_cast<uint32_t>(::GetCurrentProcessId());
    Broker broker(broker_pid);

    if (!broker.open_log(log_path)) {
        return 1;
    }

    // 1. Start helper process via anonymous pipes BEFORE initializing Winsock/sockets
    if (!broker.start_archive(helper_path, events_path, archive_log_path)) {
        return 1;
    }

    // 2. Initialize Winsock2 and bind strictly to 127.0.0.1
    WSADATA wsa{};
    int wsa_rc = ::WSAStartup(MAKEWORD(2, 2), &wsa);
    if (wsa_rc != 0) {
        std::cerr << "[BROKER] WSAStartup failed, code=" << wsa_rc << "\n";
        return 1;
    }

    SOCKET listen_sock = ::socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    if (listen_sock == INVALID_SOCKET) {
        std::cerr << "[BROKER] socket() failed, WSA error=" << ::WSAGetLastError() << "\n";
        ::WSACleanup();
        return 1;
    }

    BOOL opt = TRUE;
    ::setsockopt(
        listen_sock,
        SOL_SOCKET,
        SO_REUSEADDR,
        reinterpret_cast<const char*>(&opt),
        sizeof(opt));

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = ::htons(port);
    if (::InetPtonA(AF_INET, "127.0.0.1", &addr.sin_addr) != 1) {
        std::cerr << "[BROKER] InetPtonA failed\n";
        ::closesocket(listen_sock);
        ::WSACleanup();
        return 1;
    }

    if (::bind(listen_sock, reinterpret_cast<const sockaddr*>(&addr), sizeof(addr)) ==
        SOCKET_ERROR) {
        std::cerr << "[BROKER] bind(127.0.0.1:" << port
            << ") failed, WSA error=" << ::WSAGetLastError() << "\n";
        ::closesocket(listen_sock);
        ::WSACleanup();
        return 1;
    }

    if (::listen(listen_sock, SOMAXCONN) == SOCKET_ERROR) {
        std::cerr << "[BROKER] listen() failed, WSA error=" << ::WSAGetLastError() << "\n";
        ::closesocket(listen_sock);
        ::WSACleanup();
        return 1;
    }

    {
        std::lock_guard<std::mutex> lk(g_listen_mutex);
        g_listen_sock = listen_sock;
    }

    broker.write_log("-", "-", "LISTEN:127.0.0.1:" + std::to_string(port), "OK");
    std::cout << "[BROKER] Broker PID=" << broker_pid
        << ", Archive PID=" << broker.archive_pid() << "\n";
    std::cout << "[BROKER] Listening on 127.0.0.1:" << port << " (Ctrl+C to stop)\n";

    std::vector<std::thread> workers;

    while (!g_shutdown.load()) {
        SOCKET client_sock = ::accept(listen_sock, nullptr, nullptr);
        if (client_sock == INVALID_SOCKET) {
            if (g_shutdown.load()) {
                break;
            }
            int err = ::WSAGetLastError();
            if (err == WSAEINTR || err == WSAENOTSOCK) {
                break;
            }
            std::cerr << "[BROKER] accept() failed, WSA error=" << err << "\n";
            continue;
        }

        auto session = std::make_shared<ClientSession>(client_sock);
        broker.register_raw_session(session);
        workers.emplace_back([&broker, session]() { broker.handle_client(session); });
    }

    std::cout << "[BROKER] Shutting down...\n";
    {
        std::lock_guard<std::mutex> lk(g_listen_mutex);
        if (g_listen_sock != INVALID_SOCKET) {
            ::closesocket(g_listen_sock);
            g_listen_sock = INVALID_SOCKET;
        }
    }

    broker.close_all_clients();
    for (auto& t : workers) {
        if (t.joinable()) {
            t.join();
        }
    }

    broker.shutdown_all();
    ::WSACleanup();
    std::cout << "[BROKER] Stopped cleanly.\n";
    return 0;
}