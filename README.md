# fast-logd

**English** | [简体中文](README_CN.md)

A **lock-free, single-writer Rust log aggregation daemon** paired with a **GIL-free PyO3 client** for multi-process Python applications (FastAPI, Gunicorn, Uvicorn, Granian, Celery, multiprocessing workers, and CLI tools).

`fast-logd` drops directly into Python's standard `logging` module (or Loguru) with **zero code changes** to your existing `logging.getLogger(__name__).info(...)` calls.

---

## Why `fast-logd`?

Multi-process Python logging hits two notorious production walls:

1. **Multi-worker file lock contention & Windows rotation crashes** — Multiple workers writing and rotating the same `.log` file causes lock contention, interleaved lines, dropped logs, and `PermissionError` on Windows.
2. **GIL & P99 latency spikes** — Standard `logging` (`findCaller`, `LogRecord` allocation, formatting, disk I/O) and Python-threaded sinks contend on the GIL and inflate web API P99 latency.

`fast-logd` solves both by separating **ingestion** from **disk I/O**:

```text
Python Worker 1..N (PyO3 LogClient)
  ├─ FastLogger ──────────► CPython C-API caller line & ContextVar trace ID (~50ns, bypasses LogRecord)
  └─ Rust Background Thread (0 GIL)
       └─ Per-sink level/prefix filter + precompiled format/JSONL + batch framing + auto-reconnect
            │  Local TCP binary frames (127.0.0.1:19527)
            ▼
  [ fast-logd Single-Writer Daemon ]
    ├─ Path-deduplicated exclusive writer thread per log file (0 file locks, 0 interleaved lines)
    ├─ Safe size + daily/HH:MM rotation (closes handle before rename — Windows & Linux safe)
    ├─ Dedicated async compression worker (gzip / zip / zstd) + age/count backup pruning
    └─ --allowed-dir path whitelist + SYNC_ACK graceful flush confirmation
```

### Key Features

- **Zero file locks, zero corrupted lines**: Every target `.log` file has one exclusive writer thread inside `fast-logd`, regardless of how many worker processes write to it.
- **Exact line numbers at C-API speed**: `FastLogger` inspects `PyThreadState_GetFrame` / `PyFrame_GetBack` / `PyFrame_GetLineNumber` and `PyContextVar_Get` directly in Rust.
- **Native Free-Threaded Python (`3.14t` / `3.15t`)**: Declared with `#[pymodule(gil_used = false)]` and `#[pyclass(frozen)]` so importing `fast_logd` keeps the GIL disabled (`sys._is_gil_enabled() == False`) and executes in true multi-thread parallelism.
- **Pure Python API, zero config files required**: Configure in one line with `fast_logd.configure(...)` or add sinks dynamically with `add_file()` / `add_console()`. Optional YAML/dict loading is also available (`fast-logd[yaml]`).
- **Pre-compiled Loguru-compatible formatting & ANSI colors**: Supports `{time:YYYY-MM-DD HH:mm:ss.SSS}`, `{level:<8}`, `{name}:{line}`, `{trace_id}`, `{pid}`, `{extra[key]}`, `<green>`/`<cyan>`/`<level>` tags (auto-stripped on file sinks), and `serialize=True` JSONL output.
- **Safe rotation, async compression & retention**: Size (`"100 MB"`), daily/time (`"00:00"`), combined (`"100 MB, 00:00"`), async `gz` / `zip` / `zst` compression, and `"7 days"` / `"10 files"` retention pruning.
- **Clean exception tracebacks**: Collapses noisy Starlette/FastAPI/Uvicorn internal frames into `[... N framework frame(s) hidden ...]` while preserving user frames and full chained exceptions (`clean_traceback=True`).
- **Production guardrails**: Linux `fork()` auto-recovery, automatic exponential-backoff reconnect with sink re-registration, `ERROR`/`CRITICAL` fallback to `stderr` if the daemon is unreachable, and `--allowed-dir` directory whitelisting.
- **Single-wheel distribution**: Each wheel bundles both the PyO3 extension and the native `fast-logd` binary — target machines do not need a Rust toolchain.

### When Do You Need the `fast-logd` Daemon?

A common question is: *"Pydantic is also written in Rust — why does `fast-logd` use a separate daemon process?"*

| Mode | Separate `fast-logd` Daemon? | How It Works |
|---|---|---|
| **`stdout` / `stderr` only** (no `file` / `error_file`) | **No** | Lazy TCP connection opens **zero sockets**. Runs 100% in-process on a GIL-free Rust background thread (ideal for Docker / K8s with Fluent Bit, Vector, or Loki). |
| **Writing local `.log` files** (`file` / `error_file` / `add_file`) | **Yes** | Routes file batches over local TCP to `fast-logd`, which owns one exclusive single-writer thread per `.log` file for lock-free writes, safe rotation, async compression, and retention cleanup. |

**Why file logging needs a single-writer process across multiple workers:**
In-process Rust libraries like Pydantic perform **stateless, in-memory CPU work**, so multiple OS worker processes never share mutable state. By contrast, multiple workers writing and rotating the **same `.log` file** cannot share an in-process Rust `Mutex` or `BufWriter`:
- On **Windows**, one worker renaming a file while other workers still hold open handles fails with `PermissionError`.
- On **Linux**, renaming creates a new inode while sibling workers keep writing into the old deleted/archived file descriptor.
- Adding OS-level cross-process file locks (`flock` / `LockFileEx`) brings back lock contention and P99 latency spikes.

Separating disk ownership into a single lightweight `fast-logd` process solves all three cleanly.

---

## Installation

Each wheel includes the `fast-logd` daemon binary (installed into `.venv/bin/fast-logd` on Linux/macOS or `.venv\Scripts\fast-logd.exe` on Windows).

```bash
# Install from wheel (pip or uv)
pip install fast-logd
# or with uv
uv pip install fast-logd

# Optional: enable YAML config loader
pip install "fast-logd[yaml]"
```

---

## 30-Second Quickstart

### 1. Start the `fast-logd` daemon (or let it auto-start!)

**Single-Terminal Dev & Single-Container Docker — `fast-logd run` (recommended, zero `entrypoint.sh`):**

```bash
fast-logd run --allowed-dir logs -- uvicorn app.main:app --workers 4 --no-access-log
```

`fast-logd run` automatically binds a short Unix Domain Socket on Linux/macOS (or `127.0.0.1:0` on Windows), injects `FAST_LOGD_ADDR` into the child process, forwards `SIGTERM` to the app on container stop, waits for workers to flush, and shuts down cleanly.

**Zero-Setup Python Dev Mode — `auto_spawn=True`:**

```python
fast_logd.configure(
    file="logs/app.log",
    error_file="logs/error.log",
    auto_spawn=True,  # spawns one shared daemon per log dir & stops when supervisor exits
)
```

`auto_spawn=True` uses a cross-platform file lock so concurrent workers elect a single daemon, passes `--parent-pid` (using `multiprocessing.parent_process().pid` under `uvicorn --workers` / `--reload`) so the daemon exits automatically with your app, and is a no-op when no file sinks are configured (console-only stays daemon-free).

**Standalone Daemon (multi-container Docker Compose / K8s Sidecar / shared host daemon):**

- **Unix Domain Socket (Linux / macOS & Docker `--network=host`, zero TCP ports used):**

```bash
fast-logd --socket /tmp/fast-logd.sock --output logs/default.log --allowed-dir logs
# Client: FAST_LOGD_ADDR=unix:///tmp/fast-logd.sock
# or: fast_logd.configure(addr="unix:///tmp/fast-logd.sock", file="logs/app.log")
```

- **Dynamic ephemeral port + `--addr-file` (cross-platform / Windows friendly, no hardcoded port):**

```bash
fast-logd --bind 127.0.0.1:0 --addr-file logs/fast-logd.addr --output logs/default.log --allowed-dir logs
# Client: FAST_LOGD_ADDR=file:logs/fast-logd.addr
# or: fast_logd.configure(addr="file:logs/fast-logd.addr", file="logs/app.log")
```

- **Fixed loopback TCP (default for quick local tests & Docker bridge networks):**

```bash
fast-logd --bind 127.0.0.1:19527 --output logs/default.log --allowed-dir logs
```

> **Note**: You do not need to list every `.log` file on the daemon CLI. Clients dynamically register each file sink and its rotation/compression rules over the socket (bounded by `--allowed-dir`).
> If you only need non-blocking colored console logging (`console=True` without file sinks), you don't even need to start the daemon — zero sockets are opened.

### 2. Configure in pure Python (no YAML required)

```python
import logging
import fast_logd

fast_logd.configure(
    file="logs/app.log",
    error_file="logs/error.log",
    console=True,
    level="INFO",
    colorize=True,
    rotation="100 MB, 00:00",
    retention="7 days",
    compression="gz",
)

# Existing standard library logging works unchanged with exact line numbers!
logger = logging.getLogger("app.orders")
logger.info("order created: id=%d", 1001)

# Optional: propagate a trace ID across async tasks / threads
with fast_logd.trace_context() as trace_id:
    logger.info("charging card")
    fast_logd.get_client().info("payment_ok", order_id=1001, amount=99.5)

fast_logd.close()
```

---

## Usage Recipes

### Multi-Sink Programmatic Setup

```python
import fast_logd

fast_logd.configure(console=False)

# 1) Non-blocking colored stdout
fast_logd.add_console(level="INFO", colorize=True, filters=["sqlalchemy.engine"])

# 2) Rotating text log with custom template
fast_logd.add_file(
    "logs/app.log",
    level="INFO",
    rotation="100 MB, 00:00",
    retention="7 days",
    compression="gz",
    format="{time:YYYY-MM-DD HH:mm:ss.SSS} | {level:<8} | {trace_id} | {name}:{line} - {message}",
    filters=["uvicorn.access"],
)

# 3) Separate ERROR log with zip compression
fast_logd.add_file("logs/error.log", level="ERROR", rotation="00:00", retention="30 days", compression="zip")

# 4) Structured JSONL for ELK / Loki / Vector
fast_logd.add_file("logs/events.jsonl", level="INFO", serialize=True, compression="zst")
```

### Multi-Worker FastAPI Integration

```python
import logging
from contextlib import asynccontextmanager
from fastapi import FastAPI, Request
import fast_logd

logger = logging.getLogger("api.orders")


@asynccontextmanager
async def lifespan(_app: FastAPI):
    fast_logd.configure(
        file="logs/api.log",
        error_file="logs/api_error.log",
        rotation="100 MB, 00:00",
        retention="7 days",
        compression="gz",
        filters=["uvicorn.access"],
    )
    yield
    fast_logd.close(2000)


app = FastAPI(lifespan=lifespan)


@app.middleware("http")
async def attach_trace_id(request: Request, call_next):
    tid = request.headers.get("x-request-id") or fast_logd.next_trace_id()
    with fast_logd.trace_context(tid):
        response = await call_next(request)
        response.headers["x-request-id"] = tid
        return response


@app.get("/orders/{order_id}")
async def get_order(order_id: int):
    logger.info("fetched order_id=%d", order_id)
    return {"order_id": order_id, "trace_id": fast_logd.get_trace_id()}
```

Run with multiple workers without file-lock contention:

```bash
uvicorn examples.fastapi_app:app --workers 4 --no-access-log
```

### Clean Exception Tracebacks

With `clean_traceback=True` (default), repetitive ASGI framework plumbing frames are collapsed while preserving your business stack frames and Python 3.11+ caret highlights:

```text
2026-12-19 12:48:46.428 | ERROR    | pid=13996 | trace=tx-case-2 | demo.api:51 - request failed
Traceback (most recent call last):
  [... 4 framework frame(s) hidden ...]
  File "app/orders.py", line 74, in create_order
    raise ValueError("insufficient stock: sku=A001")
ValueError: insufficient stock: sku=A001
```

Pass `clean_traceback=False` to `configure()` if you ever want full uncollapsed frames.

### Optional YAML / Dict Configuration

Config files are completely optional. If your team prefers declarative YAML (`pip install "fast-logd[yaml]"`):

```yaml
# logging.yaml
service_name: order-service

daemon:
  addr: ${FAST_LOGD_ADDR:-127.0.0.1:19527}
  flush_ms: 10
  clean_traceback: true

sinks:
  - target: stdout
    level: INFO
    colorize: true
  - target: logs/${service_name}.log
    level: INFO
    rotation: "100 MB, 00:00"
    retention: "7 days"
    compression: gz
  - target: logs/${service_name}_error.log
    level: ERROR
    compression: zip
```

```python
import fast_logd

fast_logd.configure_from_yaml("logging.yaml")
```

### Drop-in Zero-Lock Loguru Sink

```python
import fast_logd
from loguru import logger

fast_logd.install_loguru_sink("127.0.0.1:19527")
logger.info("routed through fast-logd with zero file lock contention")
```

### FastAPI / ASGI Extension (`fast-logd-asgi`)

For zero-double-read HTTP access & audit logging in FastAPI / Starlette / Litestar (with off-GIL sensitive header & JSON body redaction via `LogClient.emit_event`), see the companion package **[fast-logd-asgi](https://github.com/Ngone6325/fast-logd-asgi)**.

### Runtime Metrics

Expose `fast_logd.stats()` to Prometheus or health checks:

```python
print(fast_logd.stats())
# {
#   'enqueued': 10000,
#   'filtered': 2500,
#   'dropped': 0,
#   'sent_batches': 84,
#   'sent_bytes': 1420800,
#   'reconnects': 0,
#   'send_errors': 0,
#   'stderr_fallbacks': 0,
# }
```

---

## Daemon CLI Reference (`fast-logd`)

| Flag | Default | Description |
|---|---|---|
| `--bind` | `127.0.0.1:19527` | Listen endpoint: TCP `host:port` (supports `:0` ephemeral port) or `unix:///path/to.sock` |
| `--socket` | *(none)* | Listen on a Unix Domain Socket path instead of TCP (Linux/macOS; zero ports used) |
| `--socket-mode` | `0600` | Octal permissions for the Unix Domain Socket file (e.g. `0600`, `0660`) |
| `--addr-file` | *(none)* | Atomically write the active endpoint (`host:port` or `unix://...`) for `file:` client discovery |
| `-o, --output` | `logs/app.log` | Default output path for `sink_id=0` |
| `--allowed-dir` | *(unrestricted)* | Allowed directory whitelist for client-registered file sinks (repeatable; **recommended in production**) |
| `--max-size-mb` | `50` | Default sink size rotation threshold in MiB (`0` disables) |
| `--rotate-daily` | `false` | Enable daily rotation on default sink |
| `--rotate-at` | *(none)* | Local daily rotation time on default sink (e.g. `"00:00"`, `"04:00"`) |
| `--max-backups` | `7` | Max rotated backup files to retain on default sink |
| `--retention-days` | `0` | Max backup age in days (`0` disables age pruning) |
| `--backup-naming` | `date` | `date` (`app.2026-12-19.log`) or `number` (`app.log.1`) |
| `--compression` | `none` | Async post-rotation compression: `none` / `gz` / `zip` / `zst` |
| `--flush-ms` | `50` | Periodic `BufWriter` flush interval (ms) |
| `--flush-kb` | `64` | Immediate flush threshold (KiB) |
| `--queue-capacity` | `4096` | Bounded batch channel capacity per file sink |
| `--parent-pid` | *(none)* | Automatically shut down gracefully once the specified parent/supervisor PID exits |

Subcommand: `fast-logd run [flags] -- <command...>` starts an embedded daemon, injects `FAST_LOGD_ADDR`, runs the child command with inherited stdio, forwards `SIGTERM` on Unix, and shuts down the daemon after the child exits so final logs are flushed.

---

## Native Rust Usage (`fast-logd-core`)

The workspace splits the pure-Rust core from the Python binding (same pattern as `fast-gmssld`):

- `crates/protocol` (`fast-logd-protocol`): wire framing & endpoints (TCP / Unix Domain Socket / `file:`).
- `crates/core` (`fast-logd-core`): **zero-`pyo3`** async batch sender, router, template compiler, redactor, and `next_trace_id()`.
- `crates/logd` (`fast-logd`): single-writer daemon binary & embeddable `SinkManager` / `writer` library.
- `crates/pyclient` (`fast-logd-client`): thin PyO3 binding wrapping `fast-logd-core`.

```toml
# Cargo.toml
[dependencies]
fast-logd-core = { git = "https://github.com/Ngone6325/fast-logd", package = "fast-logd-core" }
```

```rust
use fast_logd_core::{
    next_trace_id, now_millis, AsyncBatchSender, FormatStyle, RecordLog, SenderConfig, SinkTarget,
};

let sender = AsyncBatchSender::spawn(SenderConfig::default()).expect("start sender");
sender.add_sink(SinkTarget::Stdout, 20, vec![], FormatStyle::Text, true, None);
sender.try_enqueue_record(RecordLog {
    ts_millis: now_millis(),
    levelno: 20,
    levelname: "INFO".into(),
    logger_name: "svc.orders".into(),
    lineno: line!(),
    pid: std::process::id(),
    trace_id: next_trace_id(),
    message: "order created".into(),
    exc_text: None,
});
sender.close(std::time::Duration::from_secs(2));
```

---

## Building from Source & Running Tests

Requirements: Rust toolchain (`1.85+`) and Python `3.10–3.15` (including free-threaded `3.14t` / `3.15t`, `uv` / `maturin` / `pytest`).

```bash
# 1. Run Rust linter & unit tests
cargo clippy --workspace --all-targets -- -D warnings
cargo test -p fast-logd-protocol -p fast-logd

# 2. Build daemon + release wheels (Linux / macOS)
bash scripts/build_wheels.sh 3.12

# 2b. Build daemon + release wheels (Windows PowerShell)
powershell -ExecutionPolicy Bypass -File .\scripts\build_wheels.ps1

# 3. Install built wheel and run Python integration test suite
uv pip install --force-reinstall dist/fast_logd-*.whl
pytest -v
```

---

## License

MIT — see [LICENSE](LICENSE).
