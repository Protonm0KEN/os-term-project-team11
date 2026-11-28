# Team 11 — Wire Protocol Specification (v1.0)

**Owner:** Member 1 (Raxmanov Atabek, U2410203)  
**Transport:** Single TCP listening port (`./server <port>`) shared by clients and workers. `src/net.h` (HW2) is kept unchanged.  
**Frozen Constants:** Job IDs `T11-<n>` (`T11-1`, `T11-2`, …) · `PROTO_MAX_LINE = 4096` (aligned with `JOURNAL_LINE = 4096`) · `PROTO_MAX_CMD = 3900` · `PROTO_MAX_OUTPUT = 65536` (64 KiB).  
**Job States:** `QUEUED`, `RUNNING`, `DONE <code>`, `KILLED TIMEOUT`, `KILLED SIGNAL <n>`, `CANCELLED`.

---

## 1. Framing, Read-Loop & Lock Rules

- **Line framing (`proto_read_line`):** Every control message is one ASCII/UTF-8 line ending in `\n`, read in an `EINTR`-safe loop up to `PROTO_MAX_LINE` bytes. Unlike `net.h`'s `read_line()` (which returns `n > 0` on EOF without `\n`), `proto_read_line()` accepts a message **only** when `\n` is received. Premature EOF before `\n`, embedded `\0`, or line `>= 4096` bytes without `\n` discards the buffer and closes the socket (`ERR BAD_REQUEST\n` on garbage/overflow) — **no crash and no half-created job**.
- **Binary payload framing (`proto_read_exact` / `proto_write_all`):** `FETCH` replies and `REPORT` messages carry `<nbytes>` followed by `\n` and **exact `<nbytes>` raw bytes** (no trailing `\n` added). Multi-line output and output without a trailing newline are preserved byte-for-byte.
- **Socket safety & non-blocking locks:** Ignore `SIGPIPE` (`MSG_NOSIGNAL` / `SIG_IGN`). Never hold the job-table mutex during socket `read()` or `write()` so an idle client (`nc`) cannot block other clients.

---

## 2. Link 1 — Client ↔ Server (One Request, One Reply, Close)

Fixed integer fields come **before** `<command>` on `SUBMIT` so `<command>` can contain spaces, quotes, and pipes verbatim without escaping.

| Verb | Client → Server | Server → Client (Success) | Server → Client (Errors) | Client CLI Output & Exit Code |
| :--- | :--- | :--- | :--- | :--- |
| `submit` | `SUBMIT <timeout> <priority> <command>\n` | `OK <id>\n` | `ERR BAD_REQUEST\n` | Prints `<id>\n` to `stdout`, exit `0` (`1` on error) |
| `status` | `STATUS <id>\n` | `OK <id> <state>\n` | `ERR <id> UNKNOWN\n` | Prints `<id> <state>\n` to `stdout`, exit `0` |
| `cancel` | `CANCEL <id>\n` | `OK <id> CANCELLED\n` | `ERR <id> ALREADY FINISHED\n`<br>`ERR <id> UNKNOWN\n` | Prints `<id> CANCELLED\n` (exit `0`) or `<id> ALREADY FINISHED\n` (exit `1`) to `stdout` |
| `fetch` | `FETCH <id>\n` | `OK <nbytes>\n<raw_bytes>` | `ERR <id> NOT FINISHED\n`<br>`ERR <id> UNKNOWN\n` | Writes `<raw_bytes>` to `stdout`, exit `0`; if not finished: **0 bytes** on `stdout`, `<id> NOT FINISHED\n` on `stderr`, exit `1` |

- **Unknown ID (any verb, including foreign prefixes like `T12-99999`):** Server sends `ERR <id> UNKNOWN\n`; client prints `<id> UNKNOWN\n` to `stdout` and exits `2`.
- **Server unreachable:** `src/client.c` uses its own connect helper (since `net.h`'s `client_connect()` exits `1`) to print `client: cannot connect to <host>:<port>\n` to `stderr` and exit `3`.

---

## 3. Link 2 — Server ↔ Worker (Persistent Full-Duplex TCP)

1. **Handshake (synchronous, before worker enters pool):**  
   `HELLO <K>\n` (Worker → Server, `K >= 1`) → `OK\n` (or `ERR BAD_REQUEST\n` and close).
2. **Steady-state async streams (no `OK` acks on `REPORT`/`GOODBYE`):**  
   Prevents server-initiated `JOB`/`CANCEL` frames from racing with replies and prevents `SIGTERM` hangs. Worker serializes writes on its socket with a write mutex when `K > 1`.

| Direction | Message | Wire Format | Effect |
| :--- | :--- | :--- | :--- |
| Server → Worker | **Job** | `JOB <id> <timeout> <command>\n` | Worker forks `/bin/sh -c <command>` in its own process group |
| Server → Worker | **Cancel** | `CANCEL <id>\n` | Worker kills `-pgid` and sends `REPORT` with `CANCELLED` |
| Worker → Server | **Report** | `REPORT <id> <nbytes> <status>\n<raw_bytes>` | `<status>` is `DONE <code>`, `KILLED TIMEOUT`, `KILLED SIGNAL <n>`, or `CANCELLED`; `<nbytes>` (`<= 65536`) precedes `<status>` for clean parsing |
| Worker → Server | **Goodbye** | `GOODBYE\n` | Sent on clean `SIGTERM` shutdown after reporting all running jobs as `KILLED SIGNAL 9` |

---

## 4. Cross-Component Agreements (Members 2, 3, 4)

- **Output durability (`out/<id>`):** Worker caps captured `stdout+stderr` at 64 KiB and sends it in `REPORT`. Server writes `out/<id>` to disk **before** calling `journal_append()` and updating the job table, so `FETCH` works across machines and survives `kill -9 <server>` restarts.
- **Synchronous `CANCEL` of `RUNNING` job:** Server sends `CANCEL <id>\n` to the worker and waits for the worker's `REPORT` (or worker EOF) before sending `OK <id> CANCELLED\n` to the client.
- **Abrupt worker disconnect:** If a worker socket hits EOF without `GOODBYE`, its `RUNNING` jobs revert to `QUEUED` (journaled) so no job is stranded.
