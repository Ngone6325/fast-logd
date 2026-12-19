"""Ergonomic Python configuration & stdlib `logging` integration for `fast-logd`.

Features:
- Zero-YAML one-line `configure()` and programmatic `add_file()` / `add_console()` helpers
- Optional generic dict / YAML config loaders (`configure_from_dict()`, `configure_from_yaml()`)
- `FastLogger` subclass reading exact caller line numbers & `ContextVar` trace IDs via CPython C-API
- Optional ASGI framework stack-frame collapsing (`clean_traceback=True`)
- Loguru-compatible `rotation`, `retention`, `compression`, `format`, and ANSI `colorize`
"""

from __future__ import annotations

import atexit
import logging
import os
import re
import sys
import traceback
from contextlib import contextmanager
from contextvars import ContextVar, Token
from pathlib import Path
from string import Template
from typing import Any, Callable, Dict, Generator, Optional, Sequence, Union

from ._fast_logd import LogClient, next_trace_id

_GLOBAL_CLIENT: Optional[LogClient] = None
_ACTIVE_INTERCEPT_HANDLER: Optional["InterceptHandler"] = None
_ACTIVE_SINK_META: list[tuple[int, set[str]]] = []
_ACTIVE_FAST_LOGGER_ENABLED: bool = False
_SAVED_LOGGING_OVERHEAD: Optional[tuple[bool, bool, bool]] = None
_SAVED_LOGGER_CLASS: Optional[type[logging.Logger]] = None
_ATEXIT_REGISTERED: bool = False

TRACE_ID: ContextVar[str] = ContextVar("fast_logd_trace_id", default="")

_FRAMEWORK_PATH_MARKERS = (
    "/starlette/",
    "/fastapi/",
    "/uvicorn/",
    "/anyio/",
    "/granian/",
    "/fast_logd/",
)

_SIZE_RE = re.compile(r"^\s*(\d+(?:\.\d+)?)\s*(b|kb|kib|mb|mib|gb|gib|tb|tib)?\s*$", re.I)
_RETENTION_RE = re.compile(
    r"^\s*(\d+)\s*(day|days|d|week|weeks|w|month|months|file|files)?\s*$", re.I
)
_TIME_RE = re.compile(r"^\s*(\d{1,2}:\d{2}(?::\d{2})?)\s*$")
_ENV_VAR_RE = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}")

_LEVEL_NAME_MAP = {
    5: "TRACE",
    10: "DEBUG",
    20: "INFO",
    25: "SUCCESS",
    30: "WARNING",
    40: "ERROR",
    50: "CRITICAL",
}

# Register Loguru-compatible TRACE / SUCCESS level names so stdlib fallback `_log()` emits them cleanly.
logging.addLevelName(5, "TRACE")
logging.addLevelName(25, "SUCCESS")


def _atexit_close() -> None:
    client = _GLOBAL_CLIENT
    if client is not None:
        client.close(2000)


def _ensure_atexit() -> None:
    global _ATEXIT_REGISTERED
    if not _ATEXIT_REGISTERED:
        atexit.register(_atexit_close)
        _ATEXIT_REGISTERED = True


def get_client() -> Optional[LogClient]:
    """Return the active global `LogClient` configured via `configure()`, if any."""
    return _GLOBAL_CLIENT


def get_trace_id() -> str:
    """Return the current async/thread-local trace ID from `TRACE_ID`."""
    return TRACE_ID.get()


def set_trace_id(value: str) -> Token[str]:
    """Set the current trace ID in `TRACE_ID` and return its reset token."""
    return TRACE_ID.set(value)


@contextmanager
def trace_context(trace_id: Optional[str] = None) -> Generator[str, None, None]:
    """Context manager binding a trace ID (auto-generated if omitted) for the block scope."""
    tid = trace_id if trace_id is not None else next_trace_id()
    token = TRACE_ID.set(tid)
    try:
        yield tid
    finally:
        TRACE_ID.reset(token)


def _is_framework_frame(filename: str) -> bool:
    norm = filename.replace("\\", "/").lower()
    return any(marker in norm for marker in _FRAMEWORK_PATH_MARKERS)


def format_exc_info(exc_info: Any, *, clean_traceback: bool = True) -> Optional[str]:
    """Format exception info, optionally collapsing repetitive ASGI framework frames."""
    if not exc_info:
        return None
    if exc_info is True:
        cur = sys.exc_info()
        if cur[0] is None:
            return None
        exc_type, exc_val, exc_tb = cur
    elif isinstance(exc_info, BaseException):
        exc_type, exc_val, exc_tb = type(exc_info), exc_info, exc_info.__traceback__
    elif isinstance(exc_info, tuple) and len(exc_info) == 3:
        exc_type, exc_val, exc_tb = exc_info
    else:
        return None

    if not clean_traceback or exc_tb is None:
        return "".join(traceback.format_exception(exc_type, exc_val, exc_tb)).rstrip("\r\n")

    te = traceback.TracebackException(exc_type, exc_val, exc_tb)
    if te.__cause__ is not None or te.__context__ is not None:
        return "".join(te.format()).rstrip("\r\n")

    frames = list(te.stack)
    if not any(not _is_framework_frame(f.filename) for f in frames):
        return "".join(te.format()).rstrip("\r\n")

    out = ["Traceback (most recent call last):\n"]
    hidden_count = 0
    for f in frames:
        if _is_framework_frame(f.filename):
            hidden_count += 1
            continue
        if hidden_count > 0:
            out.append(f"  [... {hidden_count} framework frame(s) hidden ...]\n")
            hidden_count = 0
        out.extend(traceback.StackSummary.from_list([f]).format())
    if hidden_count > 0:
        out.append(f"  [... {hidden_count} framework frame(s) hidden ...]\n")
    out.extend(te.format_exception_only())
    return "".join(out).rstrip("\r\n")


def parse_rotation(rotation: Any) -> tuple[int, bool, Optional[str]]:
    """Parse Loguru-style `rotation` config into `(max_file_size_bytes, rotate_daily, rotate_at)`.

    Examples:
        - `"100 MB"` -> `(104857600, False, None)`
        - `"00:00"` -> `(0, True, "00:00")`
        - `"1 day"` / `"daily"` -> `(0, True, "00:00")`
        - `"100 MB, 00:00"` -> `(104857600, True, "00:00")`
    """
    if rotation is None or rotation is False:
        return (0, False, None)
    if isinstance(rotation, int):
        return (max(0, rotation), False, None)

    parts: list[Any]
    if isinstance(rotation, (list, tuple)):
        parts = list(rotation)
    elif isinstance(rotation, str):
        parts = [p.strip() for p in rotation.split(",") if p.strip()]
    else:
        return (0, False, None)

    max_bytes = 0
    rotate_daily = False
    rotate_at: Optional[str] = None

    for part in parts:
        if isinstance(part, int):
            max_bytes = max(max_bytes, max(0, part))
            continue
        text = str(part).strip()
        lower = text.lower()
        if not lower:
            continue

        t_match = _TIME_RE.match(lower)
        if t_match:
            rotate_daily = True
            rotate_at = t_match.group(1)
            continue

        if lower in {"daily", "midnight", "1 day", "1d", "day"}:
            rotate_daily = True
            rotate_at = rotate_at or "00:00"
            continue

        s_match = _SIZE_RE.match(lower)
        if s_match:
            value = float(s_match.group(1))
            unit = (s_match.group(2) or "b").lower()
            mult = {
                "b": 1,
                "kb": 1024,
                "kib": 1024,
                "mb": 1024 * 1024,
                "mib": 1024 * 1024,
                "gb": 1024 * 1024 * 1024,
                "gib": 1024 * 1024 * 1024,
                "tb": 1024 * 1024 * 1024 * 1024,
                "tib": 1024 * 1024 * 1024 * 1024,
            }[unit]
            max_bytes = max(max_bytes, int(value * mult))

    return (max_bytes, rotate_daily, rotate_at)


def parse_retention(retention: Any, default_backups: int = 7) -> tuple[int, int]:
    """Parse Loguru-style `retention` into `(max_backups, retention_days)`.

    - `"7 days"` / `"2 weeks"` -> `(0, 7)` / `(0, 14)` (age-based pruning)
    - `"10 files"` / `10` -> `(10, 0)` (count-based pruning)
    - `None` -> `(default_backups, 0)`
    """
    if retention is None:
        return (default_backups, 0)
    if isinstance(retention, int):
        return (max(0, retention), 0)
    if not isinstance(retention, str):
        return (default_backups, 0)

    match = _RETENTION_RE.match(retention)
    if not match:
        return (default_backups, 0)

    count = int(match.group(1))
    unit = (match.group(2) or "").lower()
    if unit in {"day", "days", "d"}:
        return (0, count)
    if unit in {"week", "weeks", "w"}:
        return (0, count * 7)
    if unit in {"month", "months"}:
        return (0, count * 30)
    return (count, 0)


def _level_to_int(level: Any) -> int:
    if isinstance(level, int):
        return level
    mapping = {
        "TRACE": 5,
        "DEBUG": 10,
        "INFO": 20,
        "SUCCESS": 25,
        "WARN": 30,
        "WARNING": 30,
        "ERROR": 40,
        "CRITICAL": 50,
        "FATAL": 50,
    }
    return mapping.get(str(level).strip().upper(), 20)


def _level_to_str(level: Any) -> str:
    if isinstance(level, int):
        return _LEVEL_NAME_MAP.get(level, str(level))
    return str(level).strip().upper()


class FastLogger(logging.Logger):
    """High-performance `logging.Logger` subclass backed by CPython C-API frame inspection in Rust."""

    _fast_client: Optional[LogClient] = None
    _fast_emit: Any = None
    _fast_min_level: int = 0
    _fast_has_ctx_var: bool = False
    _fast_trace_getter: Optional[Callable[[], str]] = None
    _fast_clean_traceback: bool = True

    def trace(
        self,
        msg: Any,
        *args: Any,
        exc_info: Any = None,
        stacklevel: int = 1,
        **kwargs: Any,
    ) -> None:
        emit = self._fast_emit
        if emit is not None and not self.disabled and not kwargs:
            if 5 < self._fast_min_level or 5 < self.level:
                return
            exc_text = (
                format_exc_info(exc_info, clean_traceback=self._fast_clean_traceback)
                if exc_info
                else None
            )
            tid = (
                None
                if self._fast_has_ctx_var
                else (self._fast_trace_getter() if self._fast_trace_getter else "")
            )
            emit(5, "TRACE", self.name, msg, args, tid, exc_text, stacklevel)
            return
        if self.isEnabledFor(5):
            self._log(5, msg, args, exc_info=exc_info, stacklevel=stacklevel, **kwargs)

    def debug(
        self,
        msg: Any,
        *args: Any,
        exc_info: Any = None,
        stacklevel: int = 1,
        **kwargs: Any,
    ) -> None:
        emit = self._fast_emit
        if emit is not None and not self.disabled and not kwargs:
            if 10 < self._fast_min_level or 10 < self.level:
                return
            exc_text = (
                format_exc_info(exc_info, clean_traceback=self._fast_clean_traceback)
                if exc_info
                else None
            )
            tid = (
                None
                if self._fast_has_ctx_var
                else (self._fast_trace_getter() if self._fast_trace_getter else "")
            )
            emit(10, "DEBUG", self.name, msg, args, tid, exc_text, stacklevel)
            return
        if self.isEnabledFor(10):
            self._log(10, msg, args, exc_info=exc_info, stacklevel=stacklevel, **kwargs)

    def info(
        self,
        msg: Any,
        *args: Any,
        exc_info: Any = None,
        stacklevel: int = 1,
        **kwargs: Any,
    ) -> None:
        emit = self._fast_emit
        if emit is not None and not self.disabled and not kwargs:
            if 20 < self._fast_min_level or 20 < self.level:
                return
            exc_text = (
                format_exc_info(exc_info, clean_traceback=self._fast_clean_traceback)
                if exc_info
                else None
            )
            tid = (
                None
                if self._fast_has_ctx_var
                else (self._fast_trace_getter() if self._fast_trace_getter else "")
            )
            emit(20, "INFO", self.name, msg, args, tid, exc_text, stacklevel)
            return
        if self.isEnabledFor(20):
            self._log(20, msg, args, exc_info=exc_info, stacklevel=stacklevel, **kwargs)

    def success(
        self,
        msg: Any,
        *args: Any,
        exc_info: Any = None,
        stacklevel: int = 1,
        **kwargs: Any,
    ) -> None:
        emit = self._fast_emit
        if emit is not None and not self.disabled and not kwargs:
            if 25 < self._fast_min_level or 25 < self.level:
                return
            exc_text = (
                format_exc_info(exc_info, clean_traceback=self._fast_clean_traceback)
                if exc_info
                else None
            )
            tid = (
                None
                if self._fast_has_ctx_var
                else (self._fast_trace_getter() if self._fast_trace_getter else "")
            )
            emit(25, "SUCCESS", self.name, msg, args, tid, exc_text, stacklevel)
            return
        if self.isEnabledFor(25):
            self._log(25, msg, args, exc_info=exc_info, stacklevel=stacklevel, **kwargs)

    def warning(
        self,
        msg: Any,
        *args: Any,
        exc_info: Any = None,
        stacklevel: int = 1,
        **kwargs: Any,
    ) -> None:
        emit = self._fast_emit
        if emit is not None and not self.disabled and not kwargs:
            if 30 < self._fast_min_level or 30 < self.level:
                return
            exc_text = (
                format_exc_info(exc_info, clean_traceback=self._fast_clean_traceback)
                if exc_info
                else None
            )
            tid = (
                None
                if self._fast_has_ctx_var
                else (self._fast_trace_getter() if self._fast_trace_getter else "")
            )
            emit(30, "WARNING", self.name, msg, args, tid, exc_text, stacklevel)
            return
        if self.isEnabledFor(30):
            self._log(30, msg, args, exc_info=exc_info, stacklevel=stacklevel, **kwargs)

    warn = warning

    def error(
        self,
        msg: Any,
        *args: Any,
        exc_info: Any = None,
        stacklevel: int = 1,
        **kwargs: Any,
    ) -> None:
        emit = self._fast_emit
        if emit is not None and not self.disabled and not kwargs:
            if 40 < self._fast_min_level or 40 < self.level:
                return
            exc_text = (
                format_exc_info(exc_info, clean_traceback=self._fast_clean_traceback)
                if exc_info
                else None
            )
            tid = (
                None
                if self._fast_has_ctx_var
                else (self._fast_trace_getter() if self._fast_trace_getter else "")
            )
            emit(40, "ERROR", self.name, msg, args, tid, exc_text, stacklevel)
            return
        if self.isEnabledFor(40):
            self._log(40, msg, args, exc_info=exc_info, stacklevel=stacklevel, **kwargs)

    def exception(
        self,
        msg: Any,
        *args: Any,
        exc_info: Any = True,
        stacklevel: int = 1,
        **kwargs: Any,
    ) -> None:
        emit = self._fast_emit
        if emit is not None and not self.disabled and not kwargs:
            if 40 < self._fast_min_level or 40 < self.level:
                return
            exc_text = (
                format_exc_info(exc_info, clean_traceback=self._fast_clean_traceback)
                if exc_info
                else None
            )
            tid = (
                None
                if self._fast_has_ctx_var
                else (self._fast_trace_getter() if self._fast_trace_getter else "")
            )
            emit(40, "ERROR", self.name, msg, args, tid, exc_text, stacklevel)
            return
        self.error(msg, *args, exc_info=exc_info, stacklevel=stacklevel + 1, **kwargs)

    def critical(
        self,
        msg: Any,
        *args: Any,
        exc_info: Any = None,
        stacklevel: int = 1,
        **kwargs: Any,
    ) -> None:
        emit = self._fast_emit
        if emit is not None and not self.disabled and not kwargs:
            if 50 < self._fast_min_level or 50 < self.level:
                return
            exc_text = (
                format_exc_info(exc_info, clean_traceback=self._fast_clean_traceback)
                if exc_info
                else None
            )
            tid = (
                None
                if self._fast_has_ctx_var
                else (self._fast_trace_getter() if self._fast_trace_getter else "")
            )
            emit(50, "CRITICAL", self.name, msg, args, tid, exc_text, stacklevel)
            return
        if self.isEnabledFor(50):
            self._log(50, msg, args, exc_info=exc_info, stacklevel=stacklevel, **kwargs)

    fatal = critical

    def log(
        self,
        level: int,
        msg: Any,
        *args: Any,
        exc_info: Any = None,
        stacklevel: int = 1,
        **kwargs: Any,
    ) -> None:
        emit = self._fast_emit
        if emit is not None and not self.disabled and not kwargs:
            if level < self._fast_min_level or level < self.level:
                return
            levelname = _LEVEL_NAME_MAP.get(level) or logging.getLevelName(level)
            exc_text = (
                format_exc_info(exc_info, clean_traceback=self._fast_clean_traceback)
                if exc_info
                else None
            )
            tid = (
                None
                if self._fast_has_ctx_var
                else (self._fast_trace_getter() if self._fast_trace_getter else "")
            )
            emit(level, levelname, self.name, msg, args, tid, exc_text, stacklevel)
            return
        if self.isEnabledFor(level):
            self._log(level, msg, args, exc_info=exc_info, stacklevel=stacklevel, **kwargs)


class InterceptHandler(logging.Handler):
    """Fallback stdlib `logging.Handler` for any custom `Logger` subclasses or `extra=` calls."""

    def __init__(
        self,
        client: LogClient,
        trace_id_getter: Optional[Callable[[], str]] = None,
        clean_traceback: bool = True,
    ) -> None:
        super().__init__()
        self._client = client
        self._emit_record = client.emit_record
        self._min_level = client.min_level()
        self._get_trace_id = trace_id_getter or TRACE_ID.get
        self._clean_traceback = clean_traceback

    def refresh_min_level(self) -> None:
        self._min_level = self._client.min_level()

    def emit(self, record: logging.LogRecord) -> None:
        levelno = record.levelno
        if levelno < self._min_level:
            return
        try:
            msg = record.getMessage() if record.args else str(record.msg)
            exc_text = (
                format_exc_info(record.exc_info, clean_traceback=self._clean_traceback)
                if record.exc_info
                else record.exc_text
            )
            self._emit_record(
                levelno,
                record.levelname,
                record.name,
                record.lineno,
                msg,
                self._get_trace_id(),
                exc_text,
            )
        except Exception:
            self.handleError(record)

    def flush(self) -> None:
        self._client.flush(2000)

    def close(self) -> None:
        # Never close the shared `LogClient` here: `logging.config.dictConfig()` (called by
        # Uvicorn / Gunicorn / Django / Flask) invokes `handler.close()` when replacing handlers.
        # Lifecycle shutdown is owned by `fast_logd.close()`, `atexit`, or framework lifespan.
        try:
            self._client.flush(2000)
        finally:
            super().close()


def _sync_stdlib_logging(client: LogClient) -> None:
    """Refresh root logger level, `InterceptHandler`, and existing `FastLogger` instances."""
    min_level = client.min_level() or logging.INFO
    logging.root.setLevel(min_level)
    if _ACTIVE_INTERCEPT_HANDLER is not None:
        _ACTIVE_INTERCEPT_HANDLER.refresh_min_level()
    if _ACTIVE_FAST_LOGGER_ENABLED:
        FastLogger._fast_min_level = min_level

    per_sink_filters = [f for _, f in _ACTIVE_SINK_META]
    globally_excluded = set.intersection(*per_sink_filters) if per_sink_filters else set()
    existing_names = list(logging.root.manager.loggerDict.keys())
    null_handler = logging.NullHandler()

    def _effective_min_level_for(logger_name: str) -> int:
        if not _ACTIVE_SINK_META:
            return min_level
        matching = [
            lvl
            for lvl, flt in _ACTIVE_SINK_META
            if not any(logger_name == ex or logger_name.startswith(f"{ex}.") for ex in flt)
        ]
        return min(matching) if matching else 255

    for name in existing_names:
        lg = logging.getLogger(name)
        if _ACTIVE_FAST_LOGGER_ENABLED and type(lg) is logging.Logger:
            lg.__class__ = FastLogger
            lg._fast_min_level = _effective_min_level_for(name)
        elif _ACTIVE_FAST_LOGGER_ENABLED and isinstance(lg, FastLogger):
            lg._fast_min_level = _effective_min_level_for(name)

        if globally_excluded and any(
            name == ex or name.startswith(f"{ex}.") for ex in globally_excluded
        ):
            lg.propagate = False
            continue
        lg.handlers = [null_handler]
        lg.propagate = True


def _activate_client(
    client: LogClient,
    *,
    trace_id_var: Optional[ContextVar[str]],
    trace_id_getter: Optional[Callable[[], str]],
    clean_traceback: bool,
    enable_fast_logger: bool,
    disable_logging_overhead: bool,
    register_atexit: bool,
) -> None:
    global _GLOBAL_CLIENT, _ACTIVE_INTERCEPT_HANDLER, _ACTIVE_SINK_META
    global _ACTIVE_FAST_LOGGER_ENABLED, _SAVED_LOGGING_OVERHEAD, _SAVED_LOGGER_CLASS

    prev = _GLOBAL_CLIENT
    if prev is not None and prev is not client:
        prev.close(1000)

    if disable_logging_overhead:
        if _SAVED_LOGGING_OVERHEAD is None:
            _SAVED_LOGGING_OVERHEAD = (
                logging.logThreads,
                logging.logProcesses,
                logging.logMultiprocessing,
            )
        logging.logThreads = False
        logging.logProcesses = False
        logging.logMultiprocessing = False
    elif _SAVED_LOGGING_OVERHEAD is not None:
        logging.logThreads, logging.logProcesses, logging.logMultiprocessing = (
            _SAVED_LOGGING_OVERHEAD
        )
        _SAVED_LOGGING_OVERHEAD = None

    resolved_ctx_var = trace_id_var
    if resolved_ctx_var is None and trace_id_getter is None:
        resolved_ctx_var = TRACE_ID
    elif resolved_ctx_var is None and getattr(trace_id_getter, "__self__", None) is not None:
        owner = getattr(trace_id_getter, "__self__")
        if isinstance(owner, ContextVar):
            resolved_ctx_var = owner

    if resolved_ctx_var is not None:
        client.set_trace_id_var(resolved_ctx_var)

    intercept_handler = InterceptHandler(
        client=client,
        trace_id_getter=trace_id_getter or (resolved_ctx_var.get if resolved_ctx_var else None),
        clean_traceback=clean_traceback,
    )
    logging.root.handlers = [intercept_handler]

    _GLOBAL_CLIENT = client
    _ACTIVE_INTERCEPT_HANDLER = intercept_handler
    _ACTIVE_SINK_META = []
    _ACTIVE_FAST_LOGGER_ENABLED = enable_fast_logger

    if enable_fast_logger:
        if _SAVED_LOGGER_CLASS is None:
            cur_cls = logging.getLoggerClass()
            _SAVED_LOGGER_CLASS = logging.Logger if cur_cls is FastLogger else cur_cls
        FastLogger._fast_client = client
        FastLogger._fast_emit = client.emit_fast
        FastLogger._fast_min_level = client.min_level() or logging.INFO
        FastLogger._fast_has_ctx_var = resolved_ctx_var is not None
        FastLogger._fast_trace_getter = trace_id_getter
        FastLogger._fast_clean_traceback = clean_traceback
        logging.setLoggerClass(FastLogger)
    else:
        FastLogger._fast_client = None
        FastLogger._fast_emit = None
        if _SAVED_LOGGER_CLASS is not None:
            logging.setLoggerClass(_SAVED_LOGGER_CLASS)
            _SAVED_LOGGER_CLASS = None

    if register_atexit:
        _ensure_atexit()


def add_console(
    *,
    stream: str = "stdout",
    level: Union[str, int] = "INFO",
    colorize: bool = True,
    filters: Optional[Sequence[str]] = None,
    format: Optional[str] = None,
    serialize: bool = False,
    client: Optional[LogClient] = None,
) -> int:
    """Add a non-blocking batched console sink (`stdout` or `stderr`) to the active client."""
    target_client = client or _GLOBAL_CLIENT
    if target_client is None:
        raise RuntimeError("fast_logd is not configured yet; call fast_logd.configure() first")

    lvl_str = _level_to_str(level)
    flt_list = [str(f) for f in (filters or ())]
    sink_id = target_client.add_console_sink(
        stream=stream,
        level=lvl_str,
        filters=flt_list,
        serialize=serialize,
        format=format,
        colorize=colorize,
    )
    if target_client is _GLOBAL_CLIENT:
        _ACTIVE_SINK_META.append((_level_to_int(level), set(flt_list)))
        _sync_stdlib_logging(target_client)
    return sink_id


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
) -> int:
    """Add a single-writer daemon-managed file sink with rotation, retention, and compression."""
    target_client = client or _GLOBAL_CLIENT
    if target_client is None:
        raise RuntimeError("fast_logd is not configured yet; call fast_logd.configure() first")

    sink_path = Path(path)
    if not sink_path.is_absolute():
        root = Path(base_dir) if base_dir is not None else Path.cwd()
        sink_path = root.joinpath(*sink_path.as_posix().split("/"))
    sink_path.parent.mkdir(parents=True, exist_ok=True)

    max_file_size, rotate_daily, rotate_at = parse_rotation(rotation)
    max_backups, retention_days = parse_retention(retention, default_backups=7)

    lvl_str = _level_to_str(level)
    flt_list = [str(f) for f in (filters or ())]
    sink_id = target_client.add_file_sink(
        path=sink_path.as_posix(),
        level=lvl_str,
        filters=flt_list,
        max_file_size=max_file_size,
        rotate_daily=rotate_daily,
        rotate_at=rotate_at,
        max_backups=max_backups,
        retention_days=retention_days,
        backup_naming=backup_naming,
        compression=compression or "",
        serialize=serialize,
        format=format,
    )
    if target_client is _GLOBAL_CLIENT:
        _ACTIVE_SINK_META.append((_level_to_int(level), set(flt_list)))
        _sync_stdlib_logging(target_client)
    return sink_id


def _dedupe_dirs(paths: Sequence[Union[str, Path]]) -> list[Path]:
    seen: set[str] = set()
    result: list[Path] = []
    for raw in paths:
        d = Path(raw).expanduser().resolve()
        key = str(d).lower() if os.name == "nt" else str(d)
        if key not in seen:
            seen.add(key)
            result.append(d)
    return result


def _maybe_auto_spawn(
    *,
    auto_spawn: bool,
    addr: Optional[str],
    sink_paths: Sequence[Union[str, Path]],
    daemon_allowed_dirs: Optional[Sequence[Union[str, Path]]],
    daemon_parent_pid: Optional[int],
) -> str:
    env_addr = os.getenv("FAST_LOGD_ADDR")
    explicit_addr = addr or env_addr
    if auto_spawn and (sink_paths or explicit_addr):
        from .daemon import ensure_daemon

        parent_dirs = _dedupe_dirs([Path(p).expanduser().resolve().parent for p in sink_paths])
        runtime_dir = parent_dirs[0] if parent_dirs else (Path.cwd() / "logs").resolve()
        allowed_dirs: Sequence[Union[str, Path]] = (
            list(daemon_allowed_dirs) if daemon_allowed_dirs is not None else parent_dirs
        )
        return ensure_daemon(
            explicit_addr,
            allowed_dirs=allowed_dirs,
            runtime_dir=runtime_dir,
            parent_pid=daemon_parent_pid,
        )
    return explicit_addr or "127.0.0.1:19527"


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
) -> LogClient:
    """Configure `fast-logd` in pure Python without any YAML or config file.

    Automatically intercepts Python's standard `logging` module using `FastLogger`
    (CPython C-API line numbers & `ContextVar` reads) so existing `logging.getLogger(__name__)`
    calls run off the GIL with zero code changes.

    Example:
        ```python
        import logging, fast_logd

        fast_logd.configure(
            file="logs/app.log",
            error_file="logs/error.log",
            rotation="100 MB, 00:00",
            retention="7 days",
            compression="gz",
        )
        logging.getLogger(__name__).info("ready")
        ```
    """
    sink_paths: list[Path] = []
    if file is not None:
        sink_paths.append(Path(file))
    if error_file is not None:
        sink_paths.append(Path(error_file))
    resolved_addr = _maybe_auto_spawn(
        auto_spawn=auto_spawn,
        addr=addr,
        sink_paths=sink_paths,
        daemon_allowed_dirs=daemon_allowed_dirs,
        daemon_parent_pid=daemon_parent_pid,
    )
    client = LogClient(
        addr=resolved_addr,
        queue_capacity=queue_capacity,
        batch_bytes=batch_bytes,
        flush_ms=flush_ms,
        fallback_stderr_on_error=fallback_stderr_on_error,
    )
    _activate_client(
        client,
        trace_id_var=trace_id_var,
        trace_id_getter=trace_id_getter,
        clean_traceback=clean_traceback,
        enable_fast_logger=enable_fast_logger,
        disable_logging_overhead=disable_logging_overhead,
        register_atexit=register_atexit,
    )

    if console:
        stream = console if isinstance(console, str) else "stdout"
        add_console(
            stream=stream,
            level=level,
            colorize=colorize,
            filters=filters,
            format=format,
            serialize=serialize,
            client=client,
        )

    if file is not None:
        add_file(
            file,
            level=level,
            rotation=rotation,
            retention=retention,
            compression=compression,
            backup_naming=backup_naming,
            filters=filters,
            format=format,
            serialize=serialize,
            client=client,
        )

    if error_file is not None:
        add_file(
            error_file,
            level="ERROR",
            rotation=rotation,
            retention=retention,
            compression=compression,
            backup_naming=backup_naming,
            filters=None,
            format=format,
            serialize=serialize,
            client=client,
        )

    _sync_stdlib_logging(client)
    return client


def load_yaml_config(path: Union[str, Path]) -> Dict[str, Any]:
    """Load a generic YAML logging config with `${ENV_VAR:-default}` expansion.

    Requires optional dependency `pyyaml` (`pip install fast-logd[yaml]`).
    """
    try:
        import yaml
    except ImportError as exc:
        raise ImportError(
            "PyYAML is required for YAML config files: install with `pip install fast-logd[yaml]`"
        ) from exc

    raw = Path(path).read_text(encoding="utf-8")

    def _replace(match: re.Match[str]) -> str:
        key = match.group(1)
        default = match.group(2)
        if key in os.environ:
            return os.environ[key]
        if default is not None:
            return default
        return match.group(0)

    rendered = _ENV_VAR_RE.sub(_replace, raw)
    data = yaml.safe_load(rendered)
    return data if isinstance(data, dict) else {}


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
) -> LogClient:
    """Configure `fast-logd` from a plain Python dictionary.

    Supports both a clean list schema (`{"sinks": [...]}`) and a named-map schema
    (`{"logging": {"console": {...}, "app": {...}}}`), with optional `daemon` / `fast_logd` settings.
    """
    daemon_cfg: Dict[str, Any] = (
        config.get("fast_logd")
        or config.get("daemon")
        or {}
    )
    root_dir = Path(base_dir) if base_dir is not None else Path.cwd()
    service_name = str(
        os.getenv("SERVICE_NAME")
        or config.get("service_name")
        or config.get("serviceName")
        or "app"
    )
    tpl_vars = {"service_name": service_name, "serviceName": service_name}

    raw_sinks: list[Dict[str, Any]] = []
    if isinstance(config.get("sinks"), list):
        raw_sinks.extend(s for s in config["sinks"] if isinstance(s, dict))
    elif isinstance(config.get("logging"), dict):
        raw_sinks.extend(s for s in config["logging"].values() if isinstance(s, dict))

    file_sink_paths: list[Path] = []
    for sink_cfg in raw_sinks:
        target = sink_cfg.get("target") if "target" in sink_cfg else sink_cfg.get("sink")
        if (
            isinstance(target, (str, Path))
            and target not in ("sys.stdout", "stdout", "sys.stderr", "stderr")
        ):
            rendered = Template(str(target)).safe_substitute(tpl_vars)
            sink_p = Path(rendered)
            if not sink_p.is_absolute():
                sink_p = root_dir.joinpath(*sink_p.as_posix().split("/"))
            file_sink_paths.append(sink_p)

    resolved_auto_spawn = bool(
        auto_spawn if auto_spawn is not None else daemon_cfg.get("auto_spawn", False)
    )
    resolved_allowed_dirs = (
        daemon_allowed_dirs
        if daemon_allowed_dirs is not None
        else daemon_cfg.get("allowed_dirs")
    )
    resolved_parent_pid = (
        daemon_parent_pid
        if daemon_parent_pid is not None
        else daemon_cfg.get("parent_pid")
    )
    resolved_addr = _maybe_auto_spawn(
        auto_spawn=resolved_auto_spawn,
        addr=addr or daemon_cfg.get("addr"),
        sink_paths=file_sink_paths,
        daemon_allowed_dirs=resolved_allowed_dirs,
        daemon_parent_pid=resolved_parent_pid,
    )
    resolved_qcap = int(
        queue_capacity if queue_capacity is not None else daemon_cfg.get("queue_capacity", 32768)
    )
    resolved_batch = int(
        batch_bytes if batch_bytes is not None else daemon_cfg.get("batch_bytes", 32768)
    )
    resolved_flush = int(
        flush_ms if flush_ms is not None else daemon_cfg.get("flush_ms", 10)
    )
    resolved_fallback = bool(
        fallback_stderr_on_error
        if fallback_stderr_on_error is not None
        else daemon_cfg.get("fallback_stderr_on_error", True)
    )
    resolved_clean_tb = bool(
        clean_traceback
        if clean_traceback is not None
        else daemon_cfg.get("clean_traceback", True)
    )

    client = LogClient(
        addr=resolved_addr,
        queue_capacity=resolved_qcap,
        batch_bytes=resolved_batch,
        flush_ms=resolved_flush,
        fallback_stderr_on_error=resolved_fallback,
    )
    _activate_client(
        client,
        trace_id_var=trace_id_var,
        trace_id_getter=trace_id_getter,
        clean_traceback=resolved_clean_tb,
        enable_fast_logger=enable_fast_logger,
        disable_logging_overhead=disable_logging_overhead,
        register_atexit=register_atexit,
    )

    for sink_cfg in raw_sinks:
        target = sink_cfg.get("target") if "target" in sink_cfg else sink_cfg.get("sink")
        if target is None:
            continue
        level = sink_cfg.get("level", "INFO")
        filters = sink_cfg.get("filters") or []
        serialize = bool(sink_cfg.get("serialize", False))
        fmt_str = sink_cfg.get("format")
        fmt_opt = str(fmt_str) if fmt_str is not None else None
        colorize = bool(sink_cfg.get("colorize", False))

        if target is sys.stdout or target in ("sys.stdout", "stdout"):
            add_console(
                stream="stdout",
                level=level,
                colorize=colorize,
                filters=filters,
                format=fmt_opt,
                serialize=serialize,
                client=client,
            )
            continue

        if target is sys.stderr or target in ("sys.stderr", "stderr"):
            add_console(
                stream="stderr",
                level=level,
                colorize=colorize,
                filters=filters,
                format=fmt_opt,
                serialize=serialize,
                client=client,
            )
            continue

        if isinstance(target, (str, Path)):
            rendered_target = Template(str(target)).safe_substitute(tpl_vars)
            add_file(
                rendered_target,
                level=level,
                rotation=sink_cfg.get("rotation"),
                retention=sink_cfg.get("retention", "7 days"),
                compression=str(sink_cfg.get("compression") or ""),
                backup_naming=str(sink_cfg.get("backup_naming", "date")),
                filters=filters,
                format=fmt_opt,
                serialize=serialize,
                base_dir=root_dir,
                client=client,
            )

    _sync_stdlib_logging(client)
    return client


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
) -> LogClient:
    """Optional helper to configure `fast-logd` from any YAML file (`pip install fast-logd[yaml]`)."""
    data = load_yaml_config(path)
    return configure_from_dict(
        data,
        base_dir=base_dir,
        addr=addr,
        auto_spawn=auto_spawn,
        daemon_allowed_dirs=daemon_allowed_dirs,
        daemon_parent_pid=daemon_parent_pid,
        trace_id_var=trace_id_var,
        trace_id_getter=trace_id_getter,
        queue_capacity=queue_capacity,
        batch_bytes=batch_bytes,
        flush_ms=flush_ms,
        fallback_stderr_on_error=fallback_stderr_on_error,
        clean_traceback=clean_traceback,
        enable_fast_logger=enable_fast_logger,
        disable_logging_overhead=disable_logging_overhead,
        register_atexit=register_atexit,
    )


def flush(timeout_ms: int = 2000) -> bool:
    """Flush the active global client and wait for daemon write confirmation."""
    client = _GLOBAL_CLIENT
    return client.flush(timeout_ms) if client is not None else True


def close(timeout_ms: int = 2000) -> bool:
    """Flush and cleanly shut down the active global client, restoring stdlib logging globals."""
    global _GLOBAL_CLIENT, _ACTIVE_INTERCEPT_HANDLER, _ACTIVE_SINK_META
    global _ACTIVE_FAST_LOGGER_ENABLED, _SAVED_LOGGING_OVERHEAD, _SAVED_LOGGER_CLASS
    client = _GLOBAL_CLIENT
    _GLOBAL_CLIENT = None
    _ACTIVE_INTERCEPT_HANDLER = None
    _ACTIVE_SINK_META = []
    _ACTIVE_FAST_LOGGER_ENABLED = False
    FastLogger._fast_client = None
    FastLogger._fast_emit = None
    FastLogger._fast_min_level = 0
    FastLogger._fast_has_ctx_var = False
    FastLogger._fast_trace_getter = None
    if _SAVED_LOGGING_OVERHEAD is not None:
        logging.logThreads, logging.logProcesses, logging.logMultiprocessing = (
            _SAVED_LOGGING_OVERHEAD
        )
        _SAVED_LOGGING_OVERHEAD = None
    if _SAVED_LOGGER_CLASS is not None:
        logging.setLoggerClass(_SAVED_LOGGER_CLASS)
        _SAVED_LOGGER_CLASS = None
    return client.close(timeout_ms) if client is not None else True


def stats() -> Dict[str, int]:
    """Return runtime counters (`enqueued`, `filtered`, `dropped`, `sent_batches`, ...) for the global client."""
    client = _GLOBAL_CLIENT
    return client.stats() if client is not None else {}
