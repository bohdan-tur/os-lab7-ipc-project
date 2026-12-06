# Інтеграційні тести T1–T6 (EventHub, Варіант 1)

Перед початком зберіть проєкт у Release:
```bat
build.bat
```

## T1. Два IPC та 5 окремих PID

1. Консоль 1 (брокер автоматично запускає `archive.exe`):
   ```bat
   out\broker.exe --port 50707 --helper out\archive.exe --events out\events.csv --log out\journal_broker.csv
   ```
   Зафіксувати виведені `Broker PID` та `Archive PID`.
2. Консолі 2, 3, 4 (три окремі процеси клієнтів):
   ```bat
   out\client.exe --port 50707 --id A
   out\client.exe --port 50707 --id B
   out\client.exe --port 50707 --id C
   ```
3. У 5-й консолі перевірити 5 різних PID:
   ```bat
   tasklist /FI "IMAGENAME eq broker.exe"
   tasklist /FI "IMAGENAME eq archive.exe"
   tasklist /FI "IMAGENAME eq client.exe"
   ```
4. У кожному клієнті виконати:
   - A: `PROBE tokA` → очікується `RES;...;OK;tokA`
   - B: `PROBE tokB` → очікується `RES;...;OK;tokB`
   - C: `PROBE tokC` → очікується `RES;...;OK;tokC`

---

## T2. Контрольний сценарій EventHub

На чистих `broker.exe` + `A`, `B`, `C`:
1. A: `SUB TEMP` → `OK;SUBSCRIBED;TEMP`
2. B: `SUB BUILD` → `OK;SUBSCRIBED;BUILD`
3. C:
   - `PUB E1 TEMP 21` → `OK;PUBLISHED;E1` (A миттєво отримує `[PUSH] EVT;EVENT;E1;TEMP;21` без `POLL`)
   - `PUB E2 BUILD OK` → `OK;PUBLISHED;E2` (B миттєво отримує `[PUSH] EVT;EVENT;E2;BUILD;OK`)
   - `PUB E3 TEMP 23` → `OK;PUBLISHED;E3` (A миттєво отримує `[PUSH] EVT;EVENT;E3;TEMP;23`, порядок `E1`→`E3` збережено)
4. A: `UNSUB TEMP` → `OK;UNSUBSCRIBED;TEMP`
5. C: `PUB E4 TEMP 25` → `OK;PUBLISHED;E4` (A **не** отримує `E4`)
6. C: `PUB E2 BUILD OK` → `ERR;DUPLICATE`
7. Будь-який клієнт: `STATS` → `TEMP=3;BUILD=1;...`
8. Перевірити `out\events.csv`: рівно 4 події (`E1`, `E2`, `E3`, `E4`), кожна один раз.

---

## T3. Конкурентність

1. A і B майже одночасно надсилають `PUB` (включно з однаковим `event_id`, напр. `PUB E10 TEMP 50`).
2. C одночасно запитує `STATS` і `PROBE conc1`.
3. Очікується: один із `PUB E10` отримує `OK`, інший — `ERR;DUPLICATE`; стан `STATS` та `events.csv` узгоджені.

---

## T4. Валідація

Через клієнт A:
1. `RAW REQ;100;A;FOOBAR` → `RES;100;ERR;UNKNOWN_OP`
2. `PUB E9 HACK 1` → `ERR;BAD_REQUEST`
3. Запустити ще один клієнт `out\client.exe --port 50707 --id A` → `ERR;DUPLICATE`
4. Перевірити, що наявні сеанси A, B, C працюють далі (`STATS`, `PROBE`).

---

## T5. Аварійний розрив клієнта

1. Закрити консоль клієнта B хрестиком або `Ctrl+C` (без команди `QUIT`).
2. Перевірити в `out\journal_broker.csv`, що брокер зафіксував EOF/розрив і вилучив підписки B.
3. Перевірити, що A та C продовжують працювати (`PUB`, `STATS`, `PROBE`).

---

## T6. Завершення допоміжного процесу (`archive.exe`)

1. Знайти PID `archive.exe` (із виводу брокера або `tasklist`).
2. Примусово завершити його:
   ```bat
   taskkill /F /PID <archive_pid>
   ```
3. У клієнті A виконати `PROBE after_kill` та `PUB E99 TEMP 1` → очікується миттєва відповідь `ERR;HELPER_ERROR` без зависання брокера.
4. Перевірити, що безпечні команди (`STATS`, `QUIT`) працюють коректно.

---

## Об'єднання журналів

Після прогону тестів злити журнали процесів у єдиний `out\journal.csv`:
```powershell
.\tests\merge_journals.ps1
```
