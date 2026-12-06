#define WIN32_LEAN_AND_MEAN
#define NOMINMAX
#include <windows.h>

#include "protocol.h"

#include <iostream>
#include <string>
#include <unordered_set>
#include <vector>

namespace {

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

HANDLE open_output_file(const std::string& path_utf8, const char* header) {
    std::wstring wpath = utf8_to_wide(path_utf8);
    HANDLE h = ::CreateFileW(
        wpath.c_str(),
        GENERIC_WRITE,
        FILE_SHARE_READ,
        nullptr,
        CREATE_ALWAYS,
        FILE_ATTRIBUTE_NORMAL,
        nullptr);
    if (h == INVALID_HANDLE_VALUE) {
        std::cerr << "[ARCHIVE] Failed to create file '" << path_utf8
                  << "', Win32 error=" << ::GetLastError() << "\n";
        return INVALID_HANDLE_VALUE;
    }
    DWORD err = ERROR_SUCCESS;
    if (!eventhub::pipe_write_all(h, header, err) || !::FlushFileBuffers(h)) {
        std::cerr << "[ARCHIVE] Failed to write header to '" << path_utf8
                  << "', Win32 error=" << (err != ERROR_SUCCESS ? err : ::GetLastError()) << "\n";
        ::CloseHandle(h);
        return INVALID_HANDLE_VALUE;
    }
    return h;
}

void write_log(
    HANDLE hLog,
    uint32_t pid,
    const std::string& client_id,
    const std::string& req_or_evt,
    const std::string& op,
    const std::string& result) {
    if (hLog == INVALID_HANDLE_VALUE) {
        return;
    }
    std::string row = eventhub::format_journal_row(
        eventhub::now_epoch_ms(), pid, "ARCHIVE", client_id, req_or_evt, op, result);
    DWORD err = ERROR_SUCCESS;
    if (eventhub::pipe_write_all(hLog, row, err)) {
        ::FlushFileBuffers(hLog);
    }
}

}  // namespace

int main(int argc, char* argv[]) {
    std::string events_path = "events.csv";
    std::string log_path = "journal_archive.csv";

    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if (arg == "--events" && i + 1 < argc) {
            events_path = argv[++i];
        } else if (arg == "--log" && i + 1 < argc) {
            log_path = argv[++i];
        } else {
            std::cerr << "[ARCHIVE] Unknown or incomplete argument: " << arg << "\n";
        }
    }

    const uint32_t pid = static_cast<uint32_t>(::GetCurrentProcessId());
    HANDLE hIn = ::GetStdHandle(STD_INPUT_HANDLE);
    HANDLE hOut = ::GetStdHandle(STD_OUTPUT_HANDLE);

    if (hIn == INVALID_HANDLE_VALUE || hIn == nullptr ||
        hOut == INVALID_HANDLE_VALUE || hOut == nullptr) {
        std::cerr << "[ARCHIVE] Invalid standard pipe handles\n";
        return 1;
    }

    HANDLE hEvents = open_output_file(events_path, eventhub::EVENTS_CSV_HEADER);
    if (hEvents == INVALID_HANDLE_VALUE) {
        return 1;
    }

    HANDLE hLog = open_output_file(log_path, eventhub::JOURNAL_CSV_HEADER);
    if (hLog == INVALID_HANDLE_VALUE) {
        ::CloseHandle(hEvents);
        return 1;
    }

    write_log(hLog, pid, "-", "-", "START", "OK");

    eventhub::PipeLineReader reader;
    std::unordered_set<std::string> saved_ids;

    int exit_code = 0;
    std::string line;
    DWORD read_err = ERROR_SUCCESS;
    bool eof = false;

    while (reader.read_line(hIn, line, eventhub::MAX_PIPE_LINE_BYTES, read_err, eof)) {
        if (line.empty()) {
            continue;
        }

        if (line == "END") {
            write_log(hLog, pid, "-", "-", "END", "OK");
            break;
        }

        std::vector<std::string> fields = eventhub::split_fields(line, ';');
        const std::string& cmd = fields[0];
        DWORD write_err = ERROR_SUCCESS;

        if (cmd == "PROBE") {
            if (fields.size() != 2 || !eventhub::is_valid_field(fields[1])) {
                write_log(hLog, pid, "-", "-", "PROBE", "ERR_BAD_REQUEST");
                if (!eventhub::pipe_write_all(hOut, "ERR;PROBE;BAD_REQUEST\n", write_err)) {
                    std::cerr << "[ARCHIVE] WriteFile failed, err=" << write_err << "\n";
                    exit_code = 1;
                    break;
                }
                continue;
            }
            const std::string& token = fields[1];
            write_log(hLog, pid, "-", token, "PROBE", "OK");
            if (!eventhub::pipe_write_all(hOut, "ACK;PROBE;" + token + "\n", write_err)) {
                std::cerr << "[ARCHIVE] WriteFile failed, err=" << write_err << "\n";
                exit_code = 1;
                break;
            }
        } else if (cmd == "SAVE") {
            if (fields.size() != 5 ||
                !eventhub::is_valid_field(fields[1]) ||
                !eventhub::is_valid_topic(fields[2]) ||
                !eventhub::is_valid_field(fields[3]) ||
                !eventhub::is_valid_field(fields[4])) {
                std::string eid = (fields.size() >= 2 && eventhub::is_valid_field(fields[1]))
                                      ? fields[1]
                                      : "UNKNOWN";
                write_log(hLog, pid, "-", eid, "SAVE", "ERR_BAD_REQUEST");
                if (!eventhub::pipe_write_all(
                        hOut, "ERR;SAVE;" + eid + ";BAD_REQUEST\n", write_err)) {
                    std::cerr << "[ARCHIVE] WriteFile failed, err=" << write_err << "\n";
                    exit_code = 1;
                    break;
                }
                continue;
            }

            const std::string& event_id = fields[1];
            const std::string& topic = fields[2];
            const std::string& value = fields[3];
            const std::string& publisher_id = fields[4];

            if (saved_ids.find(event_id) != saved_ids.end()) {
                write_log(hLog, pid, publisher_id, event_id, "SAVE", "ERR_DUPLICATE");
                if (!eventhub::pipe_write_all(
                        hOut, "ERR;SAVE;" + event_id + ";DUPLICATE\n", write_err)) {
                    std::cerr << "[ARCHIVE] WriteFile failed, err=" << write_err << "\n";
                    exit_code = 1;
                    break;
                }
                continue;
            }

            std::string csv_row = std::to_string(eventhub::now_epoch_ms()) + ";" +
                                  event_id + ";" + topic + ";" + value + ";" +
                                  publisher_id + "\n";

            DWORD file_err = ERROR_SUCCESS;
            if (!eventhub::pipe_write_all(hEvents, csv_row, file_err) ||
                !::FlushFileBuffers(hEvents)) {
                DWORD err_code = (file_err != ERROR_SUCCESS) ? file_err : ::GetLastError();
                std::cerr << "[ARCHIVE] Failed writing event " << event_id
                          << ", Win32 error=" << err_code << "\n";
                write_log(hLog, pid, publisher_id, event_id, "SAVE", "ERR_IO");
                if (!eventhub::pipe_write_all(
                        hOut, "ERR;SAVE;" + event_id + ";IO_ERROR\n", write_err)) {
                    exit_code = 1;
                    break;
                }
                continue;
            }

            saved_ids.insert(event_id);
            write_log(hLog, pid, publisher_id, event_id, "SAVE", "OK");

            if (!eventhub::pipe_write_all(hOut, "ACK;SAVE;" + event_id + "\n", write_err)) {
                std::cerr << "[ARCHIVE] WriteFile failed, err=" << write_err << "\n";
                exit_code = 1;
                break;
            }
        } else {
            write_log(hLog, pid, "-", "-", cmd, "ERR_UNKNOWN");
            if (!eventhub::pipe_write_all(hOut, "ERR;UNKNOWN;BAD_REQUEST\n", write_err)) {
                std::cerr << "[ARCHIVE] WriteFile failed, err=" << write_err << "\n";
                exit_code = 1;
                break;
            }
        }
    }

    if (!eof && read_err != ERROR_SUCCESS && line != "END") {
        std::cerr << "[ARCHIVE] Pipe read error=" << read_err << "\n";
        write_log(hLog, pid, "-", "-", "READ", "ERR");
        exit_code = 1;
    } else if (eof) {
        write_log(hLog, pid, "-", "-", "EOF", "OK");
    }

    ::FlushFileBuffers(hEvents);
    ::FlushFileBuffers(hLog);
    ::CloseHandle(hEvents);
    ::CloseHandle(hLog);
    return exit_code;
}
