"""fast-logd: Lock-free single-writer Rust log daemon & GIL-free PyO3 client for Python."""

from __future__ import annotations

import atexit
from typing import Any, Callable

from ._fast_logd import LogClient, Redactor, next_trace_id, redact_json, redact_url
from .config import (
    TRACE_ID,
    FastLogger,
    InterceptHandler,
    add_console,
    add_file,
    close,
    configure,
    configure_from_dict,
    configure_from_yaml,
    flush,
    format_exc_info,
    get_client,
    get_trace_id,
    load_yaml_config,
    parse_retention,
    parse_rotation,
    set_trace_id,
    stats,
    trace_context,
)

from .daemon import default_auto_spawn_addr, ensure_daemon, find_daemon_binary

__version__ = "0.9.2"

__all__ = [
    "__version__",
    "LogClient",
    "Redactor",
    "FastLogger",
    "InterceptHandler",
    "TRACE_ID",
    "configure",
    "configure_from_dict",
    "configure_from_yaml",
    "load_yaml_config",
    "ensure_daemon",
    "find_daemon_binary",
    "default_auto_spawn_addr",
    "add_console",
    "add_file",
    "create_client",
    "get_client",
    "flush",
    "close",
    "stats",
    "next_trace_id",
    "redact_json",
    "redact_url",
    "get_trace_id",
    "set_trace_id",
    "trace_context",
    "format_exc_info",
    "parse_rotation",
    "parse_retention",
    "make_loguru_sink",
    "install_loguru_sink",
]


def create_client(
    addr: str = "127.0.0.1:19527",
    *,
    queue_capacity: int = 32768,
    batch_bytes: int = 32768,
    flush_ms: int = 10,
    connect_timeout_ms: int = 500,
    fallback_stderr_on_error: bool = True,
    register_atexit: bool = True,
) -> LogClient:
    """Create a standalone `LogClient` without touching Python's global `logging` setup."""
    client = LogClient(
        addr=addr,
        queue_capacity=queue_capacity,
        batch_bytes=batch_bytes,
        flush_ms=flush_ms,
        connect_timeout_ms=connect_timeout_ms,
        fallback_stderr_on_error=fallback_stderr_on_error,
    )
    if register_atexit:
        atexit.register(client.close, 2000)
    return client


def make_loguru_sink(client: LogClient, sink_id: int = 0) -> Callable[[Any], None]:
    """Wrap a `LogClient` as a zero-lock Loguru sink."""
    send_raw = client.send_raw

    def _sink(message: Any) -> None:
        send_raw(str(message), sink_id)

    return _sink


def install_loguru_sink(
    addr: str = "127.0.0.1:19527",
    *,
    level: str = "INFO",
    format: str = "{time:YYYY-MM-DD HH:mm:ss.SSS} | {level:<8} | pid={process.id} | {message}",
    serialize: bool = False,
    remove_existing: bool = True,
    queue_capacity: int = 32768,
    batch_bytes: int = 32768,
    flush_ms: int = 10,
) -> LogClient:
    """One-line helper to route Loguru output into `fast-logd` without file lock contention."""
    from loguru import logger

    client = create_client(
        addr=addr,
        queue_capacity=queue_capacity,
        batch_bytes=batch_bytes,
        flush_ms=flush_ms,
        register_atexit=True,
    )
    if remove_existing:
        logger.remove()
    logger.add(
        make_loguru_sink(client),
        level=level,
        format=format,
        serialize=serialize,
        enqueue=False,
        backtrace=False,
        diagnose=False,
    )
    return client
