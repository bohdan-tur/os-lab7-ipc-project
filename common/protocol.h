#pragma once

#include <chrono>
#include <cstdint>
#include <string>
#include <vector>

#if defined(USE_WINSOCK_HELPERS) && !defined(_WINSOCK2API_)
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <winsock2.h>
#include <ws2tcpip.h>
#endif

#if defined(USE_WIN32_PIPE_HELPERS) && !defined(_WINDOWS_) && !defined(_WINBASE_)
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#endif

namespace eventhub {

inline constexpr uint16_t DEFAULT_PORT = 50707;
inline constexpr size_t MAX_REQ_BYTES = 512;
inline constexpr size_t MAX_RES_BYTES = 4096;
inline constexpr size_t MAX_EVT_BYTES = 4096;
inline constexpr size_t MAX_PIPE_LINE_BYTES = 4096;

inline constexpr const char* EVENTS_CSV_HEADER =
    "timestamp_ms;event_id;topic;value;publisher_id\n";
inline constexpr const char* JOURNAL_CSV_HEADER =
    "timestamp_ms;pid;role;client_id;req_or_evt;operation;result\n";

// Valid topics (strictly case-sensitive)
inline bool is_valid_topic(const std::string& topic) {
    return topic == "TEMP" || topic == "BUILD";
}

// Field must be non-empty and must not contain ';', '\r', or '\n'
inline bool is_valid_field(const std::string& field) {
    if (field.empty()) {
        return false;
    }
    for (char c : field) {
        if (c == ';' || c == '\r' || c == '\n' || c == '\0') {
            return false;
        }
    }
    return true;
}

// Split a frame line by delimiter (preserves trailing empty field)
inline std::vector<std::string> split_fields(const std::string& line, char delim = ';') {
    std::vector<std::string> parts;
    size_t start = 0;
    while (true) {
        size_t pos = line.find(delim, start);
        if (pos == std::string::npos) {
            parts.push_back(line.substr(start));
            break;
        }
        parts.push_back(line.substr(start, pos - start));
        start = pos + 1;
    }
    return parts;
}

// Current Unix epoch timestamp in milliseconds
inline uint64_t now_epoch_ms() {
    using namespace std::chrono;
    return static_cast<uint64_t>(
        duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count());
}

// Sanitize a field for safe CSV logging (replaces ';', '\r', '\n' with '_')
inline std::string sanitize_csv_field(const std::string& s) {
    std::string out = s;
    for (char& c : out) {
        if (c == ';' || c == '\r' || c == '\n' || c == '\0') {
            c = '_';
        }
    }
    return out;
}

// Format a unified journal CSV row (includes trailing '\n')
inline std::string format_journal_row(
    uint64_t timestamp_ms,
    uint32_t pid,
    const std::string& role,
    const std::string& client_id,
    const std::string& req_or_evt,
    const std::string& operation,
    const std::string& result) {
    return std::to_string(timestamp_ms) + ";" +
           std::to_string(pid) + ";" +
           sanitize_csv_field(role) + ";" +
           sanitize_csv_field(client_id) + ";" +
           sanitize_csv_field(req_or_evt) + ";" +
           sanitize_csv_field(operation) + ";" +
           sanitize_csv_field(result) + "\n";
}

#if defined(_WINSOCK2API_) || defined(USE_WINSOCK_HELPERS)

// Buffered TCP line reader: handles partial recv(), coalesced frames,
// optional single '\r' before '\n', and strict max_len enforcement (incl. '\n').
struct TcpLineReader {
    std::string buffer;

    bool recv_line(
        SOCKET s,
        std::string& out_line,
        size_t max_len,
        int& out_wsa_err,
        bool& out_eof) {
        out_line.clear();
        out_wsa_err = 0;
        out_eof = false;

        char chunk[1024];
        while (true) {
            size_t nl = buffer.find('\n');
            if (nl != std::string::npos) {
                if (nl + 1 > max_len) {
                    buffer.clear();
                    out_wsa_err = WSAEMSGSIZE;
                    return false;
                }
                out_line = buffer.substr(0, nl);
                if (!out_line.empty() && out_line.back() == '\r') {
                    out_line.pop_back();
                }
                buffer.erase(0, nl + 1);
                return true;
            }

            if (buffer.size() >= max_len) {
                buffer.clear();
                out_wsa_err = WSAEMSGSIZE;
                return false;
            }

            int n = ::recv(s, chunk, static_cast<int>(sizeof(chunk)), 0);
            if (n == 0) {
                out_eof = true;
                return false;
            }
            if (n == SOCKET_ERROR) {
                out_wsa_err = ::WSAGetLastError();
                return false;
            }
            buffer.append(chunk, static_cast<size_t>(n));
        }
    }
};

// Loop send() until all bytes are transmitted or an error occurs.
inline bool tcp_send_all(SOCKET s, const std::string& data, int& out_wsa_err) {
    out_wsa_err = 0;
    const char* ptr = data.data();
    size_t remaining = data.size();

    while (remaining > 0) {
        int to_send = remaining > 65536 ? 65536 : static_cast<int>(remaining);
        int sent = ::send(s, ptr, to_send, 0);
        if (sent == SOCKET_ERROR) {
            out_wsa_err = ::WSAGetLastError();
            return false;
        }
        if (sent == 0) {
            out_wsa_err = WSAECONNRESET;
            return false;
        }
        ptr += sent;
        remaining -= static_cast<size_t>(sent);
    }
    return true;
}

#endif  // _WINSOCK2API_ || USE_WINSOCK_HELPERS

#if defined(_WINDOWS_) || defined(_WINBASE_) || defined(USE_WIN32_PIPE_HELPERS)

// Buffered Win32 Pipe line reader using native ReadFile().
struct PipeLineReader {
    std::string buffer;

    bool read_line(
        HANDLE h,
        std::string& out_line,
        size_t max_len,
        DWORD& out_err,
        bool& out_eof) {
        out_line.clear();
        out_err = ERROR_SUCCESS;
        out_eof = false;

        char chunk[1024];
        while (true) {
            size_t nl = buffer.find('\n');
            if (nl != std::string::npos) {
                if (nl + 1 > max_len) {
                    buffer.clear();
                    out_err = ERROR_INSUFFICIENT_BUFFER;
                    return false;
                }
                out_line = buffer.substr(0, nl);
                if (!out_line.empty() && out_line.back() == '\r') {
                    out_line.pop_back();
                }
                buffer.erase(0, nl + 1);
                return true;
            }

            if (buffer.size() >= max_len) {
                buffer.clear();
                out_err = ERROR_INSUFFICIENT_BUFFER;
                return false;
            }

            DWORD bytes_read = 0;
            BOOL ok = ::ReadFile(h, chunk, static_cast<DWORD>(sizeof(chunk)), &bytes_read, nullptr);
            if (!ok) {
                DWORD err = ::GetLastError();
                out_err = err;
                if (err == ERROR_BROKEN_PIPE || err == ERROR_HANDLE_EOF) {
                    out_eof = true;
                }
                return false;
            }
            if (bytes_read == 0) {
                out_eof = true;
                return false;
            }
            buffer.append(chunk, static_cast<size_t>(bytes_read));
        }
    }
};

// Loop WriteFile() until all bytes are written to pipe/file handle.
inline bool pipe_write_all(HANDLE h, const std::string& data, DWORD& out_err) {
    out_err = ERROR_SUCCESS;
    const char* ptr = data.data();
    size_t remaining = data.size();

    while (remaining > 0) {
        DWORD to_write = remaining > 65536 ? 65536 : static_cast<DWORD>(remaining);
        DWORD written = 0;
        BOOL ok = ::WriteFile(h, ptr, to_write, &written, nullptr);
        if (!ok) {
            out_err = ::GetLastError();
            return false;
        }
        if (written == 0) {
            out_err = ERROR_WRITE_FAULT;
            return false;
        }
        ptr += written;
        remaining -= static_cast<size_t>(written);
    }
    return true;
}

#endif  // _WINDOWS_ || _WINBASE_ || USE_WIN32_PIPE_HELPERS

}  // namespace eventhub
