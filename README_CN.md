# fast-logd

[English](README.md) | **简体中文**

面向多进程 Python 应用（FastAPI、Gunicorn、Uvicorn、Granian、Celery、`multiprocessing` 及 CLI 工具）的 **无文件锁、单写多 Sink Rust 日志聚合守护进程 + PyO3 脱 GIL 异步客户端**。

无需修改业务代码里现有的 `logging.getLogger(__name__).info(...)` 写法，也无需强制编写任何配置文件，一行纯 Python 代码即可接入。

---

## 为什么做 `fast-logd`？

Python 多进程服务打日志在生产环境有两个经典痛点：

1. **多 Worker 写同一日志文件的文件锁争抢与 Windows 轮转报错**：多进程同时写、切分同一个 `.log` 文件极易出现锁竞争、日志行交错、丢行，在 Windows 下按大小/按天轮转更是直接报 `PermissionError`。
2. **GIL 争抢拖垮 P99 延迟**：Python 标准库 `logging`（`findCaller` 扫栈、`LogRecord` 创建、字符串格式化、磁盘 I/O）在主线程抢占 GIL，高并发下显著拉高接口 P99/P99.9 延迟。

`fast-logd` 将 **日志采集** 与 **磁盘落盘** 彻底解耦：

```text
Python Worker 1..N (PyO3 LogClient)
  ├─ FastLogger ──────────► CPython C-API 直读精确行号与 ContextVar trace_id（~50ns，绕过 LogRecord）
  └─ Rust 后台线程（0 GIL）
       └─ Per-Sink 级别/前缀过滤 + 预编译模板/JSONL + 攒批发送 + 断线重连重注册
            │  本地 TCP 二进制帧 (127.0.0.1:19527)
            ▼
  [ fast-logd 单写日志聚合守护进程 ]
    ├─ 按规范化路径去重：每个日志文件全局唯一独占 Single-Writer 线程（0 文件锁、0 行交错）
    ├─ 安全轮转：按大小 + 按天/定点 HH:MM（先关闭句柄再重命名，Windows / Linux 均无冲突）
    ├─ 独立后台压缩线程：异步 gzip / zip / zstd 压缩 + 按天数/个数自动清理历史备份
    └─ --allowed-dir 路径白名单保护 + SYNC_ACK 优雅退出落盘确认
```

### 核心特性

- **零文件锁、零乱行**：无论启动多少个 Worker，每个 `.log` 文件在 `fast-logd` 进程内只由唯一写线程顺序落盘。
- **精确行号 + 高性能**：通过 CPython C-API（`PyThreadState_GetFrame` / `PyFrame_GetBack` / `PyFrame_GetLineNumber` / `PyContextVar_Get`）直接在 Rust 侧读取调用行号与上下文 `trace_id`。
- **原生支持无 GIL Python（`3.14t` / `3.15t`）**：模块声明 `#[pymodule(gil_used = false)]` 与 `#[pyclass(frozen)]`，导入后保持 `sys._is_gil_enabled() == False`，多线程真正零锁并行写日志。
- **纯 Python 极简配置，不强制任何 YAML**：一行 `fast_logd.configure(...)` 或动态 `add_file()` / `add_console()` 即可使用；如需配置文件，也提供完全可选的通用 YAML / dict 加载器（`fast-logd[yaml]`）。
- **自定义模板与彩色控制台**：内置预编译 Loguru 兼容 `format` 模板（支持 `{time:...}`、`{level:<8}`、`{name}:{line}`、`{trace_id}`、`{pid}`、`{extra[key]}` 与 `<green>`/`<cyan>`/`<level>` 标签，文件自动去色），同时支持 `serialize=True` 输出标准 JSONL。
- **安全轮转、异步压缩与保留策略**：支持 `"100 MB"`、`"00:00"`、`"100 MB, 00:00"` 组合轮转，独立后台线程异步 `gz` / `zip` / `zst` 压缩，支持 `"7 days"` / `"10 files"` 自动清理。
- **干净的异常堆栈**：默认自动折叠 Starlette / FastAPI / Uvicorn 等 ASGI 内部框架帧为 `[... N framework frame(s) hidden ...]`，突出业务代码栈帧且保留链式异常（可通过 `clean_traceback=False` 关闭）。
- **生产级容错**：Linux `fork()` 后自动重建后台线程并重注册全部 Sink；守护进程重启自动指数退避重连；守护进程短暂不可达时 `ERROR`/`CRITICAL` 自动降级输出到 `stderr` 防止核心报错丢失。
- **单 Wheel 开箱即用**：每个 `.whl` 均内置 PyO3 扩展与原生 `fast-logd` 可执行文件，目标机器**无需安装 Rust**。

### 什么时候需要启动独立的 `fast-logd` 守护进程？

常见疑问：*“Pydantic 也是 Rust 写的，为什么不需要单独起进程，`fast-logd` 却有守护进程？”*

| 使用模式 | 是否需要启 `fast-logd` 进程 | 运行机制 |
|---|---|---|
| **只输出到 `stdout` / `stderr`**（不配 `file` / `error_file`） | **不需要** | 延迟建连、**零网络连接**，纯进程内 Rust 后台线程脱 GIL 攒批写标准输出（适合 Docker / K8s 交由 Fluent Bit、Vector、Loki 采集）。 |
| **需要写本地 `.log` 文件**（配了 `file` / `error_file` / `add_file`） | **需要** | 文件批次通过本地 TCP 汇聚给 `fast-logd`，由每个文件全局唯一的单写线程独占写盘、安全轮转、异步压缩与历史清理。 |

**为什么多 Worker 写文件需要独立的单写进程？**
Pydantic 做的是**无状态纯内存 CPU 计算**，各 Worker 进程间没有共享外部状态；而多 Worker 同时写并轮转**同一个 `.log` 文件**时，各 OS 进程内存隔离，进程内的 Rust `Mutex` 和 `BufWriter` 无法跨进程共享：
- **Windows**：Worker 1 尝试重命名切分文件时，其他 Worker 仍持有文件句柄，会直接触发 `PermissionError`。
- **Linux**：重命名会切换 inode，其他 Worker 仍往旧文件描述符写入，导致日志写进已归档或已删除的“幽灵文件”。
- **跨进程文件锁**：强行加 `flock` / `LockFileEx` 又会重新引入锁竞争、拖垮高并发 P99 延迟。

因此只在需要**落盘写文件**时才需要启用 `fast-logd` 单写守护进程；纯标准输出场景像普通 Python 扩展一样直接 `import` 即可。

---

## 安装

安装后，`fast-logd` 守护进程可执行文件会自动安装到虚拟环境脚本目录（Linux/macOS 为 `.venv/bin/fast-logd`，Windows 为 `.venv\Scripts\fast-logd.exe`）：

```bash
# 使用 pip 或 uv 安装
pip install fast-logd
# 或
uv pip install fast-logd

# 可选：需要从 YAML 文件加载配置时再安装 pyyaml
pip install "fast-logd[yaml]"
```

---

## 30 秒快速上手

### 1. 启动 `fast-logd` 守护进程（或开启单终端自动拉起）

**单终端开发 / 单容器 Docker — `fast-logd run`（推荐，无需写 `entrypoint.sh`）：**

```bash
fast-logd run --allowed-dir logs -- uvicorn app.main:app --workers 4 --no-access-log
```

`fast-logd run` 在 Linux/macOS 自动绑定短路径 Unix Domain Socket（Windows 自动使用 `127.0.0.1:0` 临时端口），自动向子进程注入 `FAST_LOGD_ADDR`，容器停止时先向业务进程转发 `SIGTERM` 等待日志刷完，再优雅刷盘退出守护进程。

**Python 一行自动附加 — `auto_spawn=True`：**

```python
fast_logd.configure(
    file="logs/app.log",
    error_file="logs/error.log",
    auto_spawn=True,  # 单终端开发直接启动即可，多个 Worker 共用同一守护进程且随主进程退出
)
```

`auto_spawn=True` 通过跨平台文件锁保证多 Worker 只拉起一个守护进程，并自动传入 `--parent-pid`（在 `uvicorn --workers` / `--reload` 下会监听 supervisor 进程，热重载不中断守护进程，主进程退出时自动清理）；仅配置控制台输出时不会拉起守护进程。

**独立守护进程模式（适合多容器 Compose / K8s Sidecar / 宿主机共享）：**

- **Unix Domain Socket（推荐 Linux / macOS 与 Docker `--network=host`，完全不占端口）：**

```bash
fast-logd --socket /tmp/fast-logd.sock --output logs/default.log --allowed-dir logs
# 客户端设置环境变量：FAST_LOGD_ADDR=unix:///tmp/fast-logd.sock
# 或代码中传参：fast_logd.configure(addr="unix:///tmp/fast-logd.sock", file="logs/app.log")
```

- **动态随机端口 + `--addr-file`（跨平台 / Windows 友好，无需写死端口）：**

```bash
fast-logd --bind 127.0.0.1:0 --addr-file logs/fast-logd.addr --output logs/default.log --allowed-dir logs
# 客户端设置环境变量：FAST_LOGD_ADDR=file:logs/fast-logd.addr
# 或代码中传参：fast_logd.configure(addr="file:logs/fast-logd.addr", file="logs/app.log")
```

- **固定回环 TCP（适合本地开发或 Docker bridge 独立网络）：**

```bash
fast-logd --bind 127.0.0.1:19527 --output logs/default.log --allowed-dir logs
```

> **提示**：不需要在命令行逐个声明所有业务 `.log` 文件——客户端连接时会自动向 `fast-logd` 注册每个文件的路径、轮转与压缩策略（受 `--allowed-dir` 白名单保护）。
> 如果你只需要非阻塞彩色控制台输出（仅 `console=True`、不写文件），甚至**无需启动守护进程**，不会建立任何网络连接。

### 2. 纯 Python 一行接入（无需 YAML）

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

# 业务代码和第三方库的 stdlib logging 一行都不用改，自带精确行号！
logger = logging.getLogger("app.orders")
logger.info("order created: id=%d", 1001)

# 可选：在异步协程或线程作用域内自动透传 trace_id
with fast_logd.trace_context() as trace_id:
    logger.info("charging card")
    fast_logd.get_client().info("payment_ok", order_id=1001, amount=99.5)

fast_logd.close()
```

---

## 常见用法

### 编程式多 Sink 组合

```python
import fast_logd

fast_logd.configure(console=False)

# 1) 非阻塞彩色控制台
fast_logd.add_console(level="INFO", colorize=True, filters=["sqlalchemy.engine"])

# 2) 按大小 + 午夜轮转的业务主日志（自定义模板）
fast_logd.add_file(
    "logs/app.log",
    level="INFO",
    rotation="100 MB, 00:00",
    retention="7 days",
    compression="gz",
    format="{time:YYYY-MM-DD HH:mm:ss.SSS} | {level:<8} | {trace_id} | {name}:{line} - {message}",
    filters=["uvicorn.access"],
)

# 3) 独立 ERROR 错误日志（zip 压缩，保留 30 天）
fast_logd.add_file("logs/error.log", level="ERROR", rotation="00:00", retention="30 days", compression="zip")

# 4) 结构化 JSONL 日志（方便 ELK / Loki / Vector 采集）
fast_logd.add_file("logs/events.jsonl", level="INFO", serialize=True, compression="zst")
```

### 多 Worker FastAPI 集成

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

多 Worker 直接启动，零文件锁竞争：

```bash
uvicorn examples.fastapi_app:app --workers 4 --no-access-log
```

### 干净的异常堆栈折叠

默认开启 `clean_traceback=True`，自动折叠冗长的 ASGI 框架内部调用帧，聚焦业务代码栈帧（完整保留 Python 3.11+ `^^^^` 高亮与链式异常）：

```text
2026-12-19 12:48:46.428 | ERROR    | pid=13996 | trace=tx-case-2 | demo.api:51 - request failed
Traceback (most recent call last):
  [... 4 framework frame(s) hidden ...]
  File "app/orders.py", line 74, in create_order
    raise ValueError("insufficient stock: sku=A001")
ValueError: insufficient stock: sku=A001
```

如需保留完整原生堆栈，在 `configure(clean_traceback=False)` 关闭即可。

### 可选 YAML / Dict 配置加载

配置文件完全可选。若偏好通过通用 YAML 管理多 Sink（需安装 `pip install "fast-logd[yaml]"`）：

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

### 一行替换 Loguru 写盘（零文件锁）

```python
import fast_logd
from loguru import logger

fast_logd.install_loguru_sink("127.0.0.1:19527")
logger.info("routed through fast-logd with zero file lock contention")
```

### FastAPI / ASGI 扩展（`fast-logd-asgi`）

如需在 FastAPI / Starlette / Litestar 中零双次读 Body 记录访问与审计日志，并利用 `LogClient.emit_event` 在 Rust 后台脱 GIL 完成敏感头与 JSON Body 脱敏，请搭配使用官方独立扩展库 **[fast-logd-asgi](https://github.com/Ngone6325/fast-logd-asgi)**。

### 运行时监控指标

通过 `fast_logd.stats()` 获取实时计数器，方便接入 Prometheus / 健康检查：

```python
print(fast_logd.stats())
# {
#   'enqueued': 10000,         # 成功入队条数
#   'filtered': 2500,          # 被级别/filters 快速过滤条数
#   'dropped': 0,              # 队列满丢弃数（正常应为 0）
#   'sent_batches': 84,        # 发送批次数
#   'sent_bytes': 1420800,     # 发送字节数
#   'reconnects': 0,           # 断线重连次数
#   'send_errors': 0,          # 发送失败次数
#   'stderr_fallbacks': 0,     # 断连/满队列时 ERROR 降级写 stderr 次数
# }
```

---

## `fast-logd` 守护进程命令行参数

| 参数 | 默认值 | 说明 |
|---|---|---|
| `--bind` | `127.0.0.1:19527` | 监听地址：TCP `host:port`（支持 `:0` 自动分配端口）或 `unix:///path/to.sock` |
| `--socket` | 无 | 改用 Unix Domain Socket 监听（Linux/macOS，零 TCP 端口占用） |
| `--socket-mode` | `0600` | Unix Domain Socket 文件八进制权限（如 `0600`、`0660`） |
| `--addr-file` | 无 | 将实际监听地址原子写入文件（配合 `--bind 127.0.0.1:0` 与客户端 `file:` 使用） |
| `-o, --output` | `logs/app.log` | 默认 `sink_id=0` 兜底输出文件 |
| `--allowed-dir` | 无（不限制） | 允许客户端动态注册写入的目录白名单（可重复传多个，**生产强烈建议开启**） |
| `--max-size-mb` | `50` | 默认 sink 按大小轮转阈值（MiB，`0` 表示关闭） |
| `--rotate-daily` | `false` | 默认 sink 开启每日轮转 |
| `--rotate-at` | 无 | 默认 sink 每日定点轮转时间，如 `"00:00"`、`"04:00"` |
| `--max-backups` | `7` | 默认 sink 最多保留备份个数 |
| `--retention-days` | `0` | 默认 sink 备份最大保留天数（`0` 表示不按天清理） |
| `--backup-naming` | `date` | `date`（`app.2026-12-19.log`）或 `number`（`app.log.1`） |
| `--compression` | `none` | 轮转后异步压缩格式：`none` / `gz` / `zip` / `zst` |
| `--flush-ms` | `50` | `BufWriter` 定时刷盘间隔（毫秒） |
| `--flush-kb` | `64` | 累计未刷盘字节数触发阈值（KiB） |
| `--queue-capacity` | `4096` | 每个文件 Sink 接收队列容量（按 Batch 计） |
| `--parent-pid` | 无 | 当指定父进程 / supervisor PID 退出后自动优雅刷盘退出 |

子命令：`fast-logd run [参数] -- <命令...>` 自动启动内嵌守护进程、注入 `FAST_LOGD_ADDR`、透传标准输入输出，在 Linux/macOS 收到 `SIGTERM` 时先通知子进程退出并等待日志刷完，再优雅停止守护进程。

---

## Rust 原生接入（`fast-logd-core`）

工作区已按与 `fast-gmssld` 一致的方式将纯 Rust 核心与 Python 绑定解耦：

- `crates/protocol`（`fast-logd-protocol`）：二进制帧协议与端点解析（TCP / Unix Domain Socket / `file:`）。
- `crates/core`（`fast-logd-core`）：**零 `pyo3` 依赖**的异步攒批客户端、路由过滤、模板编译、敏感脱敏与 `next_trace_id()`。
- `crates/logd`（`fast-logd`）：单写守护进程与可内嵌的 `SinkManager` / `writer` 库。
- `crates/pyclient`（`fast-logd-client`）：基于 `fast-logd-core` 的薄 PyO3 绑定层。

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

## 从源码编译与运行测试

需要 Rust 工具链（`1.85+`）与 Python `3.10–3.15`（含无 GIL 版 `3.14t` / `3.15t`，`uv` / `maturin` / `pytest`）：

```bash
# 1. 运行 Rust 代码检查与单元测试
cargo clippy --workspace --all-targets -- -D warnings
cargo test -p fast-logd-protocol -p fast-logd

# 2. 编译守护进程并打包 release wheel（Linux / macOS）
bash scripts/build_wheels.sh 3.12

# 2b. 编译守护进程并打包 release wheel（Windows PowerShell）
powershell -ExecutionPolicy Bypass -File .\scripts\build_wheels.ps1

# 3. 安装 wheel 并运行 Python 端到端测试套件
uv pip install --force-reinstall dist/fast_logd-*.whl
pytest -v
```

---

## 开源协议

MIT License，详见 [LICENSE](LICENSE)。
