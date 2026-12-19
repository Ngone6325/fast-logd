from __future__ import annotations

import asyncio
import logging
import os
import sys
import types
from pathlib import Path

import pytest

import fast_logd


def test_parse_rotation_all_units_and_edge_cases() -> None:
    assert fast_logd.parse_rotation("512 B") == (512, False, None)
    assert fast_logd.parse_rotation("2 KB") == (2048, False, None)
    assert fast_logd.parse_rotation("1.5 MiB") == (int(1.5 * 1024 * 1024), False, None)
    assert fast_logd.parse_rotation("1 GB") == (1024**3, False, None)
    assert fast_logd.parse_rotation("1 TB") == (1024**4, False, None)
    assert fast_logd.parse_rotation(4096) == (4096, False, None)
    assert fast_logd.parse_rotation(-10) == (0, False, None)
    assert fast_logd.parse_rotation(False) == (0, False, None)
    assert fast_logd.parse_rotation("midnight") == (0, True, "00:00")
    assert fast_logd.parse_rotation("1 day") == (0, True, "00:00")
    assert fast_logd.parse_rotation("1d") == (0, True, "00:00")
    assert fast_logd.parse_rotation("03:15:30") == (0, True, "03:15:30")
    assert fast_logd.parse_rotation(["10 MB", "02:00"]) == (10 * 1024 * 1024, True, "02:00")
    assert fast_logd.parse_rotation([2048, "daily"]) == (2048, True, "00:00")
    assert fast_logd.parse_rotation("not-a-rotation") == (0, False, None)
    assert fast_logd.parse_rotation(object()) == (0, False, None)


def test_parse_retention_all_units_and_edge_cases() -> None:
    assert fast_logd.parse_retention(None) == (7, 0)
    assert fast_logd.parse_retention(None, default_backups=3) == (3, 0)
    assert fast_logd.parse_retention(12) == (12, 0)
    assert fast_logd.parse_retention(-5) == (0, 0)
    assert fast_logd.parse_retention("3 d") == (0, 3)
    assert fast_logd.parse_retention("1 day") == (0, 1)
    assert fast_logd.parse_retention("2 weeks") == (0, 14)
    assert fast_logd.parse_retention("1 month") == (0, 30)
    assert fast_logd.parse_retention("4 files") == (4, 0)
    assert fast_logd.parse_retention("9") == (9, 0)
    assert fast_logd.parse_retention("garbage", default_backups=5) == (5, 0)
    assert fast_logd.parse_retention(object(), default_backups=4) == (4, 0)


def test_next_trace_id_format_and_uniqueness() -> None:
    ids = [fast_logd.next_trace_id() for _ in range(200)]
    assert len(set(ids)) == 200
    for tid in ids:
        assert len(tid) == 32
        int(tid, 16)  # valid hex


def test_nested_trace_context_and_async_isolation() -> None:
    assert fast_logd.get_trace_id() == ""
    with fast_logd.trace_context("outer") as outer:
        assert outer == "outer"
        assert fast_logd.get_trace_id() == "outer"
        with fast_logd.trace_context() as auto_inner:
            assert len(auto_inner) == 32
            assert fast_logd.get_trace_id() == auto_inner
        assert fast_logd.get_trace_id() == "outer"
    assert fast_logd.get_trace_id() == ""

    tok = fast_logd.set_trace_id("manual-1")
    try:
        assert fast_logd.get_trace_id() == "manual-1"
    finally:
        fast_logd.TRACE_ID.reset(tok)
    assert fast_logd.get_trace_id() == ""

    async def worker(tag: str) -> tuple[str, str]:
        with fast_logd.trace_context(tag):
            before = fast_logd.get_trace_id()
            await asyncio.sleep(0.01)
            after = fast_logd.get_trace_id()
            return before, after

    async def run_all() -> list[tuple[str, str]]:
        return await asyncio.gather(*(worker(f"req-{i}") for i in range(20)))

    results = asyncio.run(run_all())
    for i, (before, after) in enumerate(results):
        assert before == f"req-{i}"
        assert after == f"req-{i}"


def test_format_exc_info_variants_and_framework_edge_cases() -> None:
    assert fast_logd.format_exc_info(None) is None
    assert fast_logd.format_exc_info(False) is None
    assert fast_logd.format_exc_info(True) is None  # no active exception
    assert fast_logd.format_exc_info("invalid") is None

    # Active exception via `exc_info=True` and 3-tuple.
    try:
        raise ValueError("direct boom")
    except ValueError:
        from_true = fast_logd.format_exc_info(True)
        from_tuple = fast_logd.format_exc_info(sys.exc_info())
        assert from_true is not None and "ValueError: direct boom" in from_true
        assert from_tuple == from_true

    # Pure framework frames (no user frames at all) must NOT hide everything.
    fw_only: dict[str, object] = {}
    exec(
        compile("def inner():\n    raise RuntimeError('fw crash')\n", "/venv/uvicorn/main.py", "exec"),
        fw_only,
    )
    fn = fw_only["inner"]
    assert isinstance(fn, types.FunctionType)
    # Build exception whose traceback contains only framework frames.
    try:
        fn()
    except RuntimeError as exc:
        # Advance tb past this test frame to simulate pure-framework traceback.
        assert exc.__traceback__ is not None
        pure_fw_tb = exc.__traceback__.tb_next
        out = fast_logd.format_exc_info((type(exc), exc, pure_fw_tb), clean_traceback=True)
        assert out is not None
        assert "uvicorn/main.py" in out
        assert "framework frame(s) hidden" not in out

    # Implicit exception chaining (__context__) preserves full chain.
    try:
        try:
            raise ZeroDivisionError("div0")
        except ZeroDivisionError:
            raise RuntimeError("during handling")
    except RuntimeError as exc:
        chained = fast_logd.format_exc_info(exc, clean_traceback=True)
        assert chained is not None
        assert "During handling of the above exception" in chained
        assert "ZeroDivisionError: div0" in chained
        assert "RuntimeError: during handling" in chained


def test_unconfigured_guard_and_invalid_console_stream() -> None:
    fast_logd.close(1000)
    assert fast_logd.get_client() is None
    assert fast_logd.stats() == {}
    assert fast_logd.flush(1000) is True

    with pytest.raises(RuntimeError, match="not configured"):
        fast_logd.add_file("logs/fail.log")
    with pytest.raises(RuntimeError, match="not configured"):
        fast_logd.add_console()

    client = fast_logd.create_client(register_atexit=False)
    try:
        with pytest.raises(ValueError, match="invalid console stream"):
            client.add_console_sink(stream="invalid_stream")
    finally:
        client.close(1000)


def test_load_yaml_config_env_expansion_and_named_logging_map(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("APP_ENV_HOST", "127.0.0.1:29999")
    monkeypatch.delenv("UNSET_VAR", raising=False)

    yaml_file = tmp_path / "custom.yaml"
    yaml_file.write_text(
        """
serviceName: Orders
fast_logd:
  addr: ${APP_ENV_HOST:-127.0.0.1:19527}
  clean_traceback: false
  fallback_stderr_on_error: false
logging:
  console:
    sink: stdout
    level: ${UNSET_VAR:-WARNING}
    colorize: true
""".lstrip(),
        encoding="utf-8",
    )

    loaded = fast_logd.load_yaml_config(yaml_file)
    assert loaded["serviceName"] == "Orders"
    assert loaded["fast_logd"]["addr"] == "127.0.0.1:29999"
    assert loaded["logging"]["console"]["level"] == "WARNING"

    client = fast_logd.configure_from_dict(loaded, base_dir=tmp_path)
    try:
        assert client.min_level() == 30  # WARNING
        assert fast_logd.FastLogger._fast_clean_traceback is False
    finally:
        fast_logd.close(1000)


def test_close_restores_stdlib_logging_globals_and_logger_class(tmp_path: Path) -> None:
    orig_flags = (
        logging.logThreads,
        logging.logProcesses,
        logging.logMultiprocessing,
    )
    orig_cls = logging.getLoggerClass()

    # Calling configure() twice before close() must preserve the original snapshot.
    fast_logd.configure(console=True, disable_logging_overhead=True, enable_fast_logger=True)
    assert (logging.logThreads, logging.logProcesses, logging.logMultiprocessing) == (
        False,
        False,
        False,
    )
    assert logging.getLoggerClass() is fast_logd.FastLogger

    fast_logd.configure(console=True, disable_logging_overhead=True, enable_fast_logger=True)
    fast_logd.close(1000)

    assert (logging.logThreads, logging.logProcesses, logging.logMultiprocessing) == orig_flags
    assert logging.getLoggerClass() is orig_cls

    # Stdlib FileHandler with `%(process)d` must format cleanly after close().
    log_path = tmp_path / "after_close.log"
    lg = logging.getLogger("after.close.test")
    lg.handlers.clear()
    lg.propagate = False
    lg.setLevel(logging.INFO)
    fh = logging.FileHandler(log_path, encoding="utf-8")
    fh.setFormatter(logging.Formatter("pid=%(process)d %(message)s"))
    lg.addHandler(fh)
    try:
        lg.info("ok-after-close")
        fh.flush()
    finally:
        lg.removeHandler(fh)
        fh.close()

    assert f"pid={os.getpid()} ok-after-close" in log_path.read_text(encoding="utf-8")
