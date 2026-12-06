# OS Lab 7 — EventHub (IPC Project)

Локальна багатопроцесна служба подій та підписок **EventHub** (Варіант 1, Лабораторна робота №7 з дисципліни «Операційні системи», НУ «Львівська політехніка»).

## Архітектура та технології

- **ОС / Компілятор**: Windows 11 (x64), C++17, MSVC (`cl /std:c++17 /EHsc /O2`), `Ws2_32.lib`, `Psapi.lib`
- **Процеси (5+ окремих PID)**:
  - `broker.exe` — сервер-координатор (`src/broker.cpp`, Семен)
  - `archive.exe` — допоміжний процес архівації подій (`src/archive.cpp`, Богдан)
  - `client.exe` (A, B, C та режим `--bench`) — незалежні клієнтські процеси (`src/client.cpp`, Давід)
- **IPC №1 (Клієнти ↔ Брокер)**: TCP loopback (`127.0.0.1:50707`) через Winsock2
- **IPC №2 (Брокер ↔ Архів)**: два анонімні канали Win32 (`CreatePipe` + `CreateProcessW` з перенаправленням `stdin`/`stdout`)

## Структура репозиторію

```text
os-lab7-ipc-project/
├── README.md
├── build.bat
├── common/
│   └── protocol.h          # Спільні константи, парсер кадрів, TCP/Pipe I/O хелпери
├── src/
│   ├── broker.cpp          # Сервер EventHub + запуск Archive + метрики CPU/RAM
│   ├── client.cpp          # Інтерактивний клієнт + навантажувальний режим --bench (T7)
│   └── archive.cpp         # Допоміжний процес Archive + запис events.csv
├── tests/
│   ├── run_t1_t6.md        # Сценарій перевірки інтеграційних тестів T1–T6
│   └── merge_journals.ps1  # Злиття journal_broker.csv і journal_archive.csv у journal.csv
└── out/                    # Артефакти збірки та CSV-результати (у .gitignore)
```

## Контракт комунікації

### 1. Протокол Клієнт ↔ Брокер (TCP `127.0.0.1:50707`)

- Кодування: ASCII/UTF-8, розділювач `;`, кінець кадру — `\n` (LF; один `\r` перед `\n` допускається й знімається).
- Поля не містять `;`, `\r`, `\n`.
- Ліміти: `REQ` ≤ 512 байтів, `RES` / `EVT` ≤ 4096 байтів (включно з `\n`).
- Теми (`topic`): строго `TEMP` або `BUILD`.
- Коди помилок: `BAD_REQUEST`, `UNKNOWN_OP`, `NOT_FOUND`, `CONFLICT`, `BAD_STATE`, `DUPLICATE`, `HELPER_ERROR`, `BUSY`.

Формат кадрів:
- Запит: `REQ;<request_id>;<client_id>;<OP>[;<arg1>;...]\n`
- Відповідь OK: `RES;<request_id>;OK[;<data1>;...]\n`
- Відповідь ERR: `RES;<request_id>;ERR;<error_code>\n`
- Push-подія: `EVT;EVENT;<event_id>;<topic>;<value>\n`

Команди:
| Команда | Призначення | Відповідь |
|---|---|---|
| `HELLO` | Реєстрація `client_id` на з'єднанні (перший запит) | `RES;<id>;OK;WELCOME;<client_id>` або `ERR;DUPLICATE` |
| `PROBE;<token>` | Перевірка обох IPC (без зміни стану) | `RES;<id>;OK;<token>` або `ERR;HELPER_ERROR` |
| `SUB;<topic>` | Підписка на `TEMP`/`BUILD` (ідемпотентна) | `RES;<id>;OK;SUBSCRIBED;<topic>` |
| `UNSUB;<topic>` | Відписка від `TEMP`/`BUILD` | `RES;<id>;OK;UNSUBSCRIBED;<topic>` |
| `PUB;<event_id>;<topic>;<value>` | Публікація події (підтверджується після ACK архіву) | `EVT;EVENT;...` підписникам, `RES;<id>;OK;PUBLISHED;<event_id>` видавцю |
| `STATS` | Лічильники подій та активних підписок | `RES;<id>;OK;TEMP=<n>;BUILD=<m>;SUBS_TEMP=<k>;SUBS_BUILD=<p>` |
| `METRICS` | Метрики сервера для T7 | `RES;<id>;OK;PID=<pid>;CPU_US=<us>;RAM_KB=<kb>` |
| `QUIT` | Коректне завершення сеансу | `RES;<id>;OK;BYE` |

### 2. Внутрішній протокол Брокер ↔ Архів (Win32 Anonymous Pipes)

Синхронний обмін (1 рядок запиту → 1 рядок відповіді, кінець `\n`, бінарний `ReadFile`/`WriteFile`):
- `broker → archive`: `PROBE;<token>\n` → `archive → broker`: `ACK;PROBE;<token>\n`
- `broker → archive`: `SAVE;<event_id>;<topic>;<value>;<publisher_id>\n` → `archive → broker`: `ACK;SAVE;<event_id>\n` або `ERR;SAVE;<event_id>;<reason>\n`
- `broker → archive`: `END\n` (або EOF) → штатне завершення `archive.exe`.

### 3. Формати CSV

- `events.csv`: `timestamp_ms;event_id;topic;value;publisher_id`
- `journal_broker.csv` / `journal_archive.csv` / `journal.csv`: `timestamp_ms;pid;role;client_id;req_or_evt;operation;result`

## Збирання та запуск

```bat
build.bat
```

Запуск у різних консолях:
```bat
out\broker.exe --port 50707 --helper out\archive.exe --events out\events.csv --log out\journal_broker.csv
out\client.exe --port 50707 --id A
out\client.exe --port 50707 --id B
out\client.exe --port 50707 --id C
```

Навантажувальний тест T7:
```bat
out\client.exe --bench --port 50707 --clients 5 --requests 50
```

Злиття журналів:
```powershell
.\tests\merge_journals.ps1
```
