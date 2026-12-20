from __future__ import annotations

import logging
from contextlib import AbstractContextManager
from contextvars import ContextVar, Token
from pathlib import Path
from typing import Any, Callable, Dict, Optional, Sequence, Union

__version__: str
TRACE_ID: ContextVar[str]

def next_trace_id() -> str: ...
def redact_json(payload: Union[bytes, str], keys: Sequence[str], mask: str = "******") -> str: ...
def redact_url(url: str, keys: Sequence[str], mask: str = "******") -> str: ...
def get_trace_id() -> str: ...
def set_trace_id(value: str) -> Token[str]: ...
def trace_context(trace_id: Optional[str] = None) -> AbstractContextManager[str]: ...

class Redactor:
    def __init__(self, keys: Sequence[str], mask: str = "******") -> None: ...
    @property
    def keys(self) -> list[str]: ...
    @property
    def mask(self) -> str: ...
    def redact_url(self, url: str) -> str: ...
    def redact_json(self, payload: Union[bytes, str]) -> str: ...

class LogClient:
    def __init__(
        self,
        addr: str = "127.0.0.1:19527",
        queue_capacity: int = 32768,
        batch_bytes: int = 32768,
        flush_ms: int = 10,
        connect_timeout_ms: int = 500,
        fallback_stderr_on_error: bool = True,
    ) -> None: ...
    def set_trace_id_var(self, ctx_var: Optional[ContextVar[Any]]) -> None: ...
    def set_redact_config(self, keys: Optional[Sequence[str]], mask: str = "******") -> None: ...
    def redact_url(self, url: str) -> str: ...
    def add_file_sink(
        self,
        path: str,
        level: str = "INFO",
        filters: Optional[list[str]] = None,
        max_file_size: int = 0,
        rotate_daily: bool = False,
        rotate_at: Optional[str] = None,
        max_backups: int = 7,
        retention_days: int = 0,
        backup_naming: str = "date",
        compression: str = "",
        serialize: bool = False,
        format: Optional[str] = None,
    ) -> int: ...
    def add_console_sink(
        self,
        stream: str = "stdout",
        level: str = "INFO",
        filters: Optional[list[str]] = None,
        serialize: bool = False,
        format: Optional[str] = None,
        colorize: bool = False,
    ) -> int: ...
    def min_level(self) -> int: ...
    def is_enabled(self, levelno: int, logger_name: str) -> bool: ...
    @property
    def has_structured_sink(self) -> bool: ...
    @property
    def needs_event_fields(self) -> bool: ...
    def send_raw(self, message: str, sink_id: int = 0) -> bool: ...
    def emit_fast(
        self,
        levelno: int,
        levelname: str,
        logger_name: str,
        msg: Any,
        args: Optional[tuple[Any, ...]] = None,
        trace_id: Optional[str] = None,
        exc_text: Optional[str] = None,
        skip_frames: int = 1,
    ) -> bool: ...
    def emit_record(
        self,
        levelno: int,
        levelname: str,
        logger_name: str,
        lineno: int,
        message: str,
        trace_id: str = "",
        exc_text: Optional[str] = None,
    ) -> bool: ...
    def emit_event(
        self,
        levelno: int,
        levelname: str,
        logger_name: str,
        message: str,
        *,
        trace_id: Optional[str] = None,
        fields: Optional[Dict[str, Any]] = None,
        include_fields_in_text: bool = True,
        raw_pairs: Optional[Any] = None,
        raw_pairs_key: str = "headers",
        raw_payload: Optional[Union[bytes, str]] = None,
        raw_payload_key: str = "body",
        max_payload_bytes: int = 0,
        extra_pairs: Optional[Dict[str, Any]] = None,
        extra_payloads: Optional[Dict[str, Optional[Union[bytes, str]]]] = None,
        max_payload_bytes_map: Optional[Dict[str, Optional[int]]] = None,
        redact_url_fields: Optional[Sequence[str]] = None,
        redact_keys: Optional[Sequence[str]] = None,
        redact_mask: Optional[str] = None,
        redactor: Optional[Redactor] = None,
        exc_text: Optional[str] = None,
    ) -> bool: ...
    def log(self, level: str, message: str, **kwargs: Any) -> bool: ...
    def trace(self, message: str, **kwargs: Any) -> bool: ...
    def debug(self, message: str, **kwargs: Any) -> bool: ...
    def info(self, message: str, **kwargs: Any) -> bool: ...
    def success(self, message: str, **kwargs: Any) -> bool: ...
    def warning(self, message: str, **kwargs: Any) -> bool: ...
    def error(self, message: str, **kwargs: Any) -> bool: ...
    def critical(self, message: str, **kwargs: Any) -> bool: ...
    def flush(self, timeout_ms: int = 2000) -> bool: ...
    def close(self, timeout_ms: int = 2000) -> bool: ...
    def stats(self) -> Dict[str, int]: ...
    def __enter__(self) -> LogClient: ...
    def __exit__(self, exc_type: Any, exc_value: Any, traceback: Any) -> bool: ...

class FastLogger(logging.Logger):
    def trace(
        self,
        msg: Any,
        *args: Any,
        exc_info: Any = None,
        stacklevel: int = 1,
        **kwargs: Any,
    ) -> None: ...
    def success(
        self,
        msg: Any,
        *args: Any,
        exc_info: Any = None,
        stacklevel: int = 1,
        **kwargs: Any,
    ) -> None: ...

class InterceptHandler(logging.Handler):
    def __init__(
        self,
        client: LogClient,
        trace_id_getter: Optional[Callable[[], str]] = None,
        clean_traceback: bool = True,
    ) -> None: ...
    def refresh_min_level(self) -> None: ...

def configure(
    *,
    addr: Optional[str] = None,
    auto_spawn: bool = False,
    daemon_allowed_dirs: Optional[Sequence[Union[str, Path]]] = None,
    daemon_parent_pid: Optional[int] = None,
    console: Union[bool, str] = True,
    file: Optional[Union[str, Path]] = None,
    error_file: Optional[Union[str, Path]] = None,
    level: Union[str, int] = "INFO",
    colorize: bool = True,
    format: Optional[str] = None,
    serialize: bool = False,
    rotation: Any = None,
    retention: Any = "7 days",
    compression: str = "",
    backup_naming: str = "date",
    filters: Optional[Sequence[str]] = None,
    trace_id_var: Optional[ContextVar[str]] = None,
    trace_id_getter: Optional[Callable[[], str]] = None,
    queue_capacity: int = 32768,
    batch_bytes: int = 32768,
    flush_ms: int = 10,
    fallback_stderr_on_error: bool = True,
    clean_traceback: bool = True,
    enable_fast_logger: bool = True,
    disable_logging_overhead: bool = True,
    register_atexit: bool = True,
) -> LogClient: ...

def add_console(
    *,
    stream: str = "stdout",
    level: Union[str, int] = "INFO",
    colorize: bool = True,
    filters: Optional[Sequence[str]] = None,
    format: Optional[str] = None,
    serialize: bool = False,
    client: Optional[LogClient] = None,
) -> int: ...

def add_file(
    path: Union[str, Path],
    *,
    level: Union[str, int] = "INFO",
    rotation: Any = None,
    retention: Any = "7 days",
    compression: str = "",
    backup_naming: str = "date",
    filters: Optional[Sequence[str]] = None,
    format: Optional[str] = None,
    serialize: bool = False,
    base_dir: Optional[Union[str, Path]] = None,
    client: Optional[LogClient] = None,
) -> int: ...

def load_yaml_config(path: Union[str, Path]) -> Dict[str, Any]: ...

def configure_from_dict(
    config: Dict[str, Any],
    *,
    base_dir: Optional[Union[str, Path]] = None,
    addr: Optional[str] = None,
    auto_spawn: Optional[bool] = None,
    daemon_allowed_dirs: Optional[Sequence[Union[str, Path]]] = None,
    daemon_parent_pid: Optional[int] = None,
    trace_id_var: Optional[ContextVar[str]] = None,
    trace_id_getter: Optional[Callable[[], str]] = None,
    queue_capacity: Optional[int] = None,
    batch_bytes: Optional[int] = None,
    flush_ms: Optional[int] = None,
    fallback_stderr_on_error: Optional[bool] = None,
    clean_traceback: Optional[bool] = None,
    enable_fast_logger: bool = True,
    disable_logging_overhead: bool = True,
    register_atexit: bool = True,
) -> LogClient: ...

def configure_from_yaml(
    path: Union[str, Path],
    *,
    base_dir: Optional[Union[str, Path]] = None,
    addr: Optional[str] = None,
    auto_spawn: Optional[bool] = None,
    daemon_allowed_dirs: Optional[Sequence[Union[str, Path]]] = None,
    daemon_parent_pid: Optional[int] = None,
    trace_id_var: Optional[ContextVar[str]] = None,
    trace_id_getter: Optional[Callable[[], str]] = None,
    queue_capacity: Optional[int] = None,
    batch_bytes: Optional[int] = None,
    flush_ms: Optional[int] = None,
    fallback_stderr_on_error: Optional[bool] = None,
    clean_traceback: Optional[bool] = None,
    enable_fast_logger: bool = True,
    disable_logging_overhead: bool = True,
    register_atexit: bool = True,
) -> LogClient: ...

def find_daemon_binary(explicit: Optional[Union[str, Path]] = None) -> Path: ...
def default_auto_spawn_addr(runtime_dir: Union[str, Path]) -> str: ...
def ensure_daemon(
    addr: Optional[str] = None,
    *,
    allowed_dirs: Optional[Sequence[Union[str, Path]]] = None,
    default_output: Optional[Union[str, Path]] = None,
    runtime_dir: Optional[Union[str, Path]] = None,
    socket_mode: str = "0600",
    parent_pid: Optional[int] = None,
    startup_timeout: float = 5.0,
    binary: Optional[Union[str, Path]] = None,
) -> str: ...
def create_client(
    addr: str = "127.0.0.1:19527",
    *,
    queue_capacity: int = 32768,
    batch_bytes: int = 32768,
    flush_ms: int = 10,
    connect_timeout_ms: int = 500,
    fallback_stderr_on_error: bool = True,
    register_atexit: bool = True,
) -> LogClient: ...

def get_client() -> Optional[LogClient]: ...
def flush(timeout_ms: int = 2000) -> bool: ...
def close(timeout_ms: int = 2000) -> bool: ...
def stats() -> Dict[str, int]: ...
def format_exc_info(exc_info: Any, *, clean_traceback: bool = True) -> Optional[str]: ...
def parse_rotation(rotation: Any) -> tuple[int, bool, Optional[str]]: ...
def parse_retention(retention: Any, default_backups: int = 7) -> tuple[int, int]: ...
def make_loguru_sink(client: LogClient, sink_id: int = 0) -> Callable[[Any], None]: ...
def install_loguru_sink(
    addr: str = "127.0.0.1:19527",
    *,
    level: str = "INFO",
    format: str = ...,
    serialize: bool = False,
    remove_existing: bool = True,
    queue_capacity: int = 32768,
    batch_bytes: int = 32768,
    flush_ms: int = 10,
) -> LogClient: ...
