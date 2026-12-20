from __future__ import annotations

import asyncio
import gzip
import inspect
import json
import logging
import multiprocessing
import os
import subprocess
import sys
import sysconfig
import threading
import time
import types
import zipfile
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

import fast_logd

if TYPE_CHECKING:
    from conftest import DaemonHandle


def _mp_worker(worker_id: int, addr: str, log_path: str, count: int) -> None:
    fast_logd.configure(addr=addr, console=False, file=log_path, level="INFO")
    lg = logging.getLogger(f"mp.worker.{worker_id}")
    for seq in range(count):
        lg.info("worker=%d seq=%d marker=END", worker_id, seq)
    fast_logd.close(5000)


def test_parse_rotation_and_retention_helpers() -> None:
    assert fast_logd.parse_rotation("100 MB") == (100 * 1024 * 1024, False, None)
    assert fast_logd.parse_rotation("00:00") == (0, True, "00:00")
    assert fast_logd.parse_rotation("daily") == (0, True, "00:00")
    assert fast_logd.parse_rotation("50 MB, 04:30") == (50 * 1024 * 1024, True, "04:30")
    assert fast_logd.parse_rotation(None) == (0, False, None)

    assert fast_logd.parse_retention("7 days") == (0, 7)
    assert fast_logd.parse_retention("2 weeks") == (0, 14)
    assert fast_logd.parse_retention("10 files") == (10, 0)
    assert fast_logd.parse_retention(5) == (5, 0)


def test_pure_python_configure_exact_lineno_and_level_routing(daemon: DaemonHandle) -> None:
    app_log = daemon.log_dir / "app.log"
    err_log = daemon.log_dir / "error.log"

    client = fast_logd.configure(
        addr=daemon.addr,
        console=False,
        file=app_log,
        error_file=err_log,
        level="INFO",
    )

    lg = logging.getLogger("test.exact")
    lg.debug("should be filtered out")

    expected_info_line = inspect.currentframe().f_lineno + 1  # type: ignore[union-attr]
    lg.info("order=%d status=%s", 42, "created")

    expected_dict_line = inspect.currentframe().f_lineno + 1  # type: ignore[union-attr]
    lg.warning("user=%(user)s quota=%(q)d", {"user": "alice", "q": 95})

    expected_err_line = inspect.currentframe().f_lineno + 1  # type: ignore[union-attr]
    lg.error("payment failed: code=%d", 502)

    assert client.flush(3000)
    st = client.stats()
    assert st["dropped"] == 0
    assert st["send_errors"] == 0

    app_text = app_log.read_text(encoding="utf-8")
    err_text = err_log.read_text(encoding="utf-8")

    assert "should be filtered out" not in app_text
    assert f"test.exact:{expected_info_line} - order=42 status=created" in app_text
    assert f"test.exact:{expected_dict_line} - user=alice quota=95" in app_text
    assert f"test.exact:{expected_err_line} - payment failed: code=502" in app_text
    # Default format omits `trace=` cleanly when no trace ID is bound.
    assert "trace=" not in app_text

    assert "order=42" not in err_text
    assert f"test.exact:{expected_err_line} - payment failed: code=502" in err_text


def test_dynamic_add_file_filters_jsonl_and_custom_template(daemon: DaemonHandle) -> None:
    app_log = daemon.log_dir / "filtered.log"
    jsonl_log = daemon.log_dir / "structured.jsonl"

    client = fast_logd.configure(addr=daemon.addr, console=False)
    fast_logd.add_file(
        app_log,
        level="INFO",
        filters=["noisy.sql"],
        format="{time:HH:mm:ss} | {level:<7} | {name}:{line} | {trace_id} | {message}",
    )
    fast_logd.add_file(jsonl_log, level="DEBUG", serialize=True)

    noisy = logging.getLogger("noisy.sql.Engine")
    biz = logging.getLogger("biz.checkout")

    noisy.info("SELECT 1")
    biz.debug("verbose debug event")
    with fast_logd.trace_context("req-777"):
        biz.info("checkout ok")
        client.info("metric_recorded", latency_ms=12.5, ok=True)

    assert fast_logd.flush(3000)

    filtered_text = app_log.read_text(encoding="utf-8")
    assert "SELECT 1" not in filtered_text
    assert "verbose debug event" not in filtered_text
    assert "biz.checkout:" in filtered_text
    assert "| req-777 | checkout ok" in filtered_text

    json_lines = [json.loads(line) for line in jsonl_log.read_text(encoding="utf-8").splitlines()]
    msgs = {row["msg"]: row for row in json_lines}
    assert "SELECT 1" in msgs
    assert "verbose debug event" in msgs
    assert msgs["checkout ok"]["trace_id"] == "req-777"
    assert msgs["metric_recorded"]["trace_id"] == "req-777"
    assert msgs["metric_recorded"]["latency_ms"] == 12.5
    assert msgs["metric_recorded"]["ok"] is True


def test_trace_context_propagation_and_reset(daemon: DaemonHandle) -> None:
    log_file = daemon.log_dir / "trace.log"
    fast_logd.configure(addr=daemon.addr, console=False, file=log_file, level="INFO")
    lg = logging.getLogger("trace.demo")

    lg.info("before")
    with fast_logd.trace_context("trace-alpha") as tid:
        assert tid == "trace-alpha"
        assert fast_logd.get_trace_id() == "trace-alpha"
        lg.info("inside")
    assert fast_logd.get_trace_id() == ""
    lg.info("after")

    assert fast_logd.flush(3000)
    lines = log_file.read_text(encoding="utf-8").splitlines()
    assert len(lines) == 3
    assert "trace=" not in lines[0]
    assert "trace=trace-alpha" in lines[1]
    assert "trace=" not in lines[2]


def test_rotation_async_gzip_compression_and_retention(daemon: DaemonHandle) -> None:
    rot_log = daemon.log_dir / "rotating.log"
    fast_logd.configure(
        addr=daemon.addr,
        console=False,
        file=rot_log,
        level="INFO",
        rotation="512 B",
        retention="2 files",
        compression="gz",
        backup_naming="date",
        batch_bytes=256,
    )
    lg = logging.getLogger("rot.test")
    for batch in range(6):
        for i in range(6):
            lg.info("rotation-payload-%02d-%02d %s", batch, i, "X" * 40)
        assert fast_logd.flush(3000)

    # Allow background compression + retention thread to finish post-rotate jobs.
    deadline = time.monotonic() + 5.0
    gz_files: list[Path] = []
    while time.monotonic() < deadline:
        gz_files = sorted(daemon.log_dir.glob("rotating.*.log.gz"))
        uncompressed_backups = list(daemon.log_dir.glob("rotating.*.log"))
        if len(gz_files) == 2 and not uncompressed_backups:
            break
        time.sleep(0.05)

    assert rot_log.exists()
    assert len(gz_files) == 2
    content = gzip.decompress(gz_files[0].read_bytes()).decode("utf-8")
    assert "rotation-payload-" in content


def test_multiprocess_zero_lock_integrity(daemon: DaemonHandle) -> None:
    mp_log = daemon.log_dir / "multiprocess.log"
    workers = 4
    per_worker = 250

    ctx = multiprocessing.get_context("spawn")
    procs = [
        ctx.Process(target=_mp_worker, args=(w, daemon.addr, str(mp_log), per_worker))
        for w in range(workers)
    ]
    for p in procs:
        p.start()
    for p in procs:
        p.join(timeout=30)
        assert p.exitcode == 0

    lines = mp_log.read_text(encoding="utf-8").splitlines()
    assert len(lines) == workers * per_worker
    for line in lines:
        assert "marker=END" in line
        assert line.endswith("marker=END")


def test_traceback_collapsing_and_chained_exceptions(daemon: DaemonHandle) -> None:
    err_log = daemon.log_dir / "exc.log"
    fast_logd.configure(
        addr=daemon.addr,
        console=False,
        file=err_log,
        level="ERROR",
        clean_traceback=True,
    )

    # 1. Synthetic framework frames collapsed when user frame exists.
    def user_boom() -> None:
        raise ValueError("invalid sku")

    fw_ns: dict[str, object] = {"user_boom": user_boom}
    exec(
        compile("def dispatch():\n    user_boom()\n", "/site-packages/starlette/routing.py", "exec"),
        fw_ns,
    )
    fw_dispatch = fw_ns["dispatch"]
    assert isinstance(fw_dispatch, types.FunctionType)

    try:
        fw_dispatch()
    except ValueError as exc:
        clean_tb = fast_logd.format_exc_info(exc, clean_traceback=True)
        full_tb = fast_logd.format_exc_info(exc, clean_traceback=False)
        assert clean_tb is not None and full_tb is not None
        assert "framework frame(s) hidden" in clean_tb
        assert "in user_boom" in clean_tb
        assert "starlette/routing.py" not in clean_tb
        assert "starlette/routing.py" in full_tb

        logging.getLogger("exc.api").exception("failed handling request\n")

    # 2. Chained exceptions remain intact without losing root cause.
    try:
        try:
            raise KeyError("missing_key")
        except KeyError as inner:
            raise RuntimeError("outer_error") from inner
    except RuntimeError as outer:
        chained = fast_logd.format_exc_info(outer, clean_traceback=True)
        assert chained is not None
        assert "KeyError: 'missing_key'" in chained
        assert "The above exception was the direct cause" in chained
        assert "RuntimeError: outer_error" in chained

    assert fast_logd.flush(3000)
    logged = err_log.read_text(encoding="utf-8")
    assert "failed handling request\nTraceback (most recent call last):" in logged
    assert "failed handling request\n\nTraceback" not in logged
    assert "framework frame(s) hidden" in logged
    assert "ValueError: invalid sku" in logged


def test_optional_dict_and_yaml_config(daemon: DaemonHandle, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TEST_LOG_SVC", "billing")
    yaml_path = tmp_path / "logging.yaml"
    yaml_path.write_text(
        f"""
service_name: ${{TEST_LOG_SVC:-fallback}}
daemon:
  addr: {daemon.addr}
  flush_ms: 10
sinks:
  - target: logs/${{service_name}}.log
    level: INFO
    rotation: "10 MB"
    retention: "5 files"
  - target: logs/${{service_name}}_err.log
    level: ERROR
""".lstrip(),
        encoding="utf-8",
    )

    fast_logd.configure_from_yaml(yaml_path, base_dir=tmp_path)
    lg = logging.getLogger("yaml.test")
    lg.info("yaml info ok")
    lg.error("yaml error ok")
    assert fast_logd.flush(3000)

    assert "yaml info ok" in (daemon.log_dir / "billing.log").read_text(encoding="utf-8")
    assert "yaml error ok" in (daemon.log_dir / "billing_err.log").read_text(encoding="utf-8")
    assert "yaml info ok" not in (daemon.log_dir / "billing_err.log").read_text(encoding="utf-8")


def test_pure_console_mode_without_daemon() -> None:
    code = """
import logging
import fast_logd

client = fast_logd.configure(
    addr="127.0.0.1:1",
    console=True,
    colorize=True,
    level="INFO",
)
with fast_logd.trace_context("console-trace"):
    logging.getLogger("cli.app").info("pure console works")
assert client.flush(2000)
st = client.stats()
assert st["send_errors"] == 0, st
client.close(2000)
"""
    proc = subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        timeout=15,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    assert "pure console works" in proc.stdout
    assert "trace=console-trace" in proc.stdout
    assert "\x1b[" in proc.stdout


def test_daemon_allowed_dir_blocks_escape(daemon: DaemonHandle, tmp_path: Path) -> None:
    escaped = tmp_path / "outside.log"
    client = fast_logd.create_client(addr=daemon.addr, flush_ms=10, register_atexit=False)
    try:
        client.add_file_sink(path=escaped.as_posix(), level="INFO")
        client.info("should be rejected by daemon")
        assert client.flush(1000) is False
        assert not escaped.exists()
    finally:
        client.close(1000)


def test_daemon_restart_auto_reconnect_and_sink_reregistration(tmp_path: Path) -> None:
    from conftest import _find_daemon_binary, _free_port, _wait_tcp

    binary = _find_daemon_binary()
    log_dir = tmp_path / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    app_log = log_dir / "reconnect.log"
    addr = f"127.0.0.1:{_free_port()}"

    def start_daemon() -> subprocess.Popen[bytes]:
        p = subprocess.Popen(
            [
                str(binary),
                "--bind",
                addr,
                "--output",
                str(log_dir / "default.log"),
                "--allowed-dir",
                str(log_dir),
                "--flush-ms",
                "10",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
        )
        _wait_tcp(addr)
        return p

    proc1 = start_daemon()
    proc2: subprocess.Popen[bytes] | None = None
    try:
        client = fast_logd.configure(
            addr=addr, console=False, file=app_log, level="INFO", flush_ms=10
        )
        lg = logging.getLogger("reconnect.test")
        lg.info("before-restart")
        assert client.flush(3000)
        assert "before-restart" in app_log.read_text(encoding="utf-8")

        # Hard-stop daemon and restart a fresh daemon process on the same port.
        proc1.terminate()
        proc1.wait(timeout=5)
        proc2 = start_daemon()

        # Client must detect broken pipe, reconnect, re-register sink, and persist new logs.
        for i in range(5):
            lg.info("after-restart-%d", i)
            if client.flush(2000):
                break
            time.sleep(0.05)

        lg.info("after-restart-final")
        assert client.flush(3000)

        text = app_log.read_text(encoding="utf-8")
        assert "before-restart" in text
        assert "after-restart-final" in text
        assert client.stats()["reconnects"] >= 1
    finally:
        fast_logd.close(2000)
        for p in (proc1, proc2):
            if p is not None and p.poll() is None:
                p.terminate()
                try:
                    p.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    p.kill()


def test_error_fallback_to_stderr_when_daemon_unreachable(tmp_path: Path) -> None:
    log_file = tmp_path / "unreachable.log"
    code = f"""
import logging
import fast_logd

client = fast_logd.configure(
    addr="127.0.0.1:1",
    console=False,
    file=r"{log_file}",
    level="INFO",
    flush_ms=10,
    fallback_stderr_on_error=True,
)
lg = logging.getLogger("fallback.test")
lg.info("info-should-not-hit-stderr")
lg.error("critical-error-preserved")
client.flush(1000)
st = client.stats()
assert st["stderr_fallbacks"] >= 1, st
client.close(1000)
"""
    proc = subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        timeout=15,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    assert "critical-error-preserved" in proc.stderr
    assert "info-should-not-hit-stderr" not in proc.stderr


def test_zip_zstd_compression_and_numbered_rotation(daemon: DaemonHandle) -> None:
    zip_log = daemon.log_dir / "zipped.log"
    zst_log = daemon.log_dir / "zstded.log"

    fast_logd.configure(addr=daemon.addr, console=False, batch_bytes=256)
    fast_logd.add_file(
        zip_log,
        level="INFO",
        rotation="512 B",
        retention="2 files",
        compression="zip",
        backup_naming="number",
    )
    fast_logd.add_file(
        zst_log,
        level="INFO",
        rotation="512 B",
        retention="2 files",
        compression="zst",
        backup_naming="date",
    )

    lg = logging.getLogger("comp.multi")
    for batch in range(6):
        for i in range(6):
            lg.info("comp-batch-%02d-%02d %s", batch, i, "Z" * 40)
        assert fast_logd.flush(3000)

    deadline = time.monotonic() + 5.0
    zip_backups: list[Path] = []
    zst_backups: list[Path] = []
    while time.monotonic() < deadline:
        zip_backups = sorted(daemon.log_dir.glob("zipped.log.*.zip"))
        zst_backups = sorted(daemon.log_dir.glob("zstded.*.log.zst"))
        pending_tmp = list(daemon.log_dir.glob("*.tmp"))
        pending_zip_raw = [
            p for p in daemon.log_dir.glob("zipped.log.*") if p.suffix != ".zip"
        ]
        pending_zst_raw = list(daemon.log_dir.glob("zstded.*.log"))
        if (
            1 <= len(zip_backups) <= 2
            and 1 <= len(zst_backups) <= 2
            and not pending_tmp
            and not pending_zip_raw
            and not pending_zst_raw
        ):
            break
        time.sleep(0.05)

    assert zip_log.exists() and zst_log.exists()
    assert 1 <= len(zip_backups) <= 2
    assert 1 <= len(zst_backups) <= 2

    with zipfile.ZipFile(zip_backups[0], "r") as zf:
        names = zf.namelist()
        assert len(names) == 1
        assert "comp-batch-" in zf.read(names[0]).decode("utf-8")
    assert zst_backups[0].stat().st_size > 0


def test_fast_logger_levels_kwargs_fallback_and_client_context_manager(
    daemon: DaemonHandle,
) -> None:
    log_file = daemon.log_dir / "levels.log"
    fast_logd.configure(addr=daemon.addr, console=False, file=log_file, level="DEBUG")

    lg = logging.getLogger("levels.edge")
    lg.setLevel(logging.WARNING)
    lg.info("suppressed-by-logger-level")
    lg.warning("warning-passes")
    lg.critical("critical-passes")
    lg.log(35, "custom-level-35")
    # Passing `extra=` triggers stdlib `_log()` -> `InterceptHandler` fallback seamlessly.
    lg.error("fallback-with-extra", extra={"custom_field": 123})

    lg.disabled = True
    lg.error("suppressed-when-disabled")
    lg.disabled = False

    assert fast_logd.flush(3000)
    text = log_file.read_text(encoding="utf-8")
    assert "suppressed-by-logger-level" not in text
    assert "suppressed-when-disabled" not in text
    assert "warning-passes" in text
    assert "critical-passes" in text
    assert "custom-level-35" in text
    assert "fallback-with-extra" in text

    # Standalone `LogClient` context manager + `make_loguru_sink` + `send_raw`.
    raw_log = daemon.log_dir / "raw.log"
    with fast_logd.create_client(addr=daemon.addr, register_atexit=False) as client:
        sid = client.add_file_sink(raw_log.as_posix(), level="INFO")
        sink_fn = fast_logd.make_loguru_sink(client, sink_id=sid)
        sink_fn("raw-line-via-loguru-wrapper")
        client.critical("structured-critical", code=500, logger="svc.raw")
        assert client.flush(3000)

    raw_text = raw_log.read_text(encoding="utf-8")
    assert "raw-line-via-loguru-wrapper" in raw_text
    assert "structured-critical" in raw_text
    assert "code=500" in raw_text


def test_asyncio_concurrent_tasks_trace_id_integrity(daemon: DaemonHandle) -> None:
    log_file = daemon.log_dir / "async_trace.log"
    fast_logd.configure(addr=daemon.addr, console=False, file=log_file, level="INFO")
    lg = logging.getLogger("async.worker")

    async def task(idx: int) -> None:
        tid = f"async-req-{idx:02d}"
        with fast_logd.trace_context(tid):
            lg.info("start=%02d", idx)
            await asyncio.sleep(0.005 * (idx % 4))
            lg.info("done=%02d", idx)

    async def main() -> None:
        await asyncio.gather(*(task(i) for i in range(16)))

    asyncio.run(main())
    assert fast_logd.flush(3000)

    lines = log_file.read_text(encoding="utf-8").splitlines()
    assert len(lines) == 32
    for idx in range(16):
        tid = f"trace=async-req-{idx:02d}"
        assert any(tid in line and f"start={idx:02d}" in line for line in lines)
        assert any(tid in line and f"done={idx:02d}" in line for line in lines)


@pytest.mark.skipif(sys.platform != "linux", reason="Linux fork() only (macOS forbids multi-threaded fork)")
def test_posix_fork_auto_recovers_background_sender(daemon: DaemonHandle) -> None:
    fork_log = daemon.log_dir / "forked.log"
    client = fast_logd.configure(addr=daemon.addr, console=False, file=fork_log, level="INFO")
    lg = logging.getLogger("fork.test")
    lg.info("before-fork-parent")
    assert client.flush(3000)

    pid = os.fork()  # type: ignore[attr-defined]
    if pid == 0:
        try:
            lg.info("from-child-pid=%d", os.getpid())
            ok = client.flush(3000)
            os._exit(0 if ok else 2)
        except BaseException:
            os._exit(3)
    else:
        _, status = os.waitpid(pid, 0)
        assert os.WIFEXITED(status) and os.WEXITSTATUS(status) == 0
        lg.info("after-fork-parent")
        assert client.flush(3000)

        text = fork_log.read_text(encoding="utf-8")
        assert "before-fork-parent" in text
        assert f"from-child-pid={pid}" in text
        assert "after-fork-parent" in text


def test_multithread_parallel_logging_and_free_threaded_gil_disabled(
    daemon: DaemonHandle,
) -> None:
    """Verify true multi-threaded safety (and GIL stays disabled on 3.14t / 3.15t)."""
    is_free_threaded = bool(sysconfig.get_config_var("Py_GIL_DISABLED"))
    if is_free_threaded:
        assert hasattr(sys, "_is_gil_enabled")
        assert sys._is_gil_enabled() is False, "importing fast_logd must not re-enable the GIL"
        # Fresh subprocess with `-W error::RuntimeWarning` proves zero GIL-reenable warning.
        check = subprocess.run(
            [
                sys.executable,
                "-W",
                "error::RuntimeWarning",
                "-c",
                "import sys, fast_logd; assert sys._is_gil_enabled() is False",
            ],
            capture_output=True,
            text=True,
            timeout=15,
            check=False,
        )
        assert check.returncode == 0, check.stderr

    mt_log = daemon.log_dir / "multithread.log"
    client = fast_logd.configure(addr=daemon.addr, console=False, file=mt_log, level="INFO")
    lg = logging.getLogger("mt.parallel")

    num_threads = 8
    per_thread = 250
    errors: list[BaseException] = []
    barrier = threading.Barrier(num_threads)

    def run_thread(tid: int) -> None:
        try:
            barrier.wait(timeout=5)
            with fast_logd.trace_context(f"thr-{tid}"):
                for seq in range(per_thread):
                    lg.info("thread=%d seq=%d ok=1", tid, seq)
        except BaseException as exc:
            errors.append(exc)

    threads = [threading.Thread(target=run_thread, args=(t,)) for t in range(num_threads)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=30)

    assert not errors, errors
    assert client.flush(5000)
    assert client.stats()["dropped"] == 0

    lines = mt_log.read_text(encoding="utf-8").splitlines()
    assert len(lines) == num_threads * per_thread
    for t in range(num_threads):
        tag = f"trace=thr-{t}"
        t_lines = [line for line in lines if tag in line]
        assert len(t_lines) == per_thread
        assert all(f"thread={t} " in line and line.endswith("ok=1") for line in t_lines)


def test_emit_event_off_gil_redaction_text_and_jsonl(daemon: DaemonHandle) -> None:
    text_log = daemon.log_dir / "event.log"
    json_log = daemon.log_dir / "event.jsonl"

    client = fast_logd.configure(addr=daemon.addr, console=False)
    fast_logd.add_file(text_log, level="INFO")
    fast_logd.add_file(json_log, level="INFO", serialize=True)

    # Direct standalone helper
    redacted_str = fast_logd.redact_json(
        b'{"user":"alice","nested":{"password":"secret","ok":1}}',
        ["password"],
        "***",
    )
    assert "secret" not in redacted_str
    assert "***" in redacted_str

    with fast_logd.trace_context("ev-trace-1"):
        ok = client.emit_event(
            20,
            "INFO",
            "generic.worker",
            "POST /login 200 1.25ms",
            fields={"method": "POST", "status": 200, "duration_ms": 1.25, "api_key": "k-999"},
            include_fields_in_text=False,
            raw_pairs=[(b"authorization", b"Bearer secret-tok"), (b"user-agent", b"pytest")],
            raw_pairs_key="headers",
            raw_payload=b'{"user":"alice","password":"my-password","nested":{"client_secret":"s1"}}',
            raw_payload_key="body",
            max_payload_bytes=0,
            redact_keys=["authorization", "password", "secret", "api_key"],
            redact_mask="******",
        )
        assert ok

    assert client.flush(3000)

    text = text_log.read_text(encoding="utf-8")
    assert "trace=ev-trace-1" in text
    assert "POST /login 200 1.25ms" in text
    assert "Bearer secret-tok" not in text
    assert "my-password" not in text
    assert "s1" not in text
    assert '"authorization":"******"' in text
    assert '"password":"******"' in text

    rows = [json.loads(line) for line in json_log.read_text(encoding="utf-8").splitlines()]
    assert len(rows) == 1
    row = rows[0]
    assert row["trace_id"] == "ev-trace-1"
    assert row["status"] == 200
    assert row["api_key"] == "******"
    assert row["headers"]["authorization"] == "******"
    assert row["headers"]["user-agent"] == "pytest"
    assert row["body"]["user"] == "alice"
    assert row["body"]["password"] == "******"
    assert row["body"]["nested"]["client_secret"] == "******"


def test_emit_event_multi_payload_pairs_and_url_redaction(daemon: DaemonHandle) -> None:
    text_log = daemon.log_dir / "multi_event.log"
    json_log = daemon.log_dir / "multi_event.jsonl"

    client = fast_logd.configure(addr=daemon.addr, console=False)
    fast_logd.add_file(text_log, level="INFO")
    fast_logd.add_file(json_log, level="INFO", serialize=True)

    assert (
        fast_logd.redact_url(
            "https://svc:topsecret@api.example.com/pay?api_key=sk_123&order=9&token=abc",
            ["api_key", "token"],
        )
        == "https://svc:******@api.example.com/pay?api_key=******&order=9&token=******"
    )

    with fast_logd.trace_context("ev-multi-1"):
        ok = client.emit_event(
            20,
            "INFO",
            "http.client",
            "httpx POST https://api.example.com/pay 200 12.50ms",
            fields={
                "direction": "outbound",
                "url": "https://user:pw@api.example.com/pay?api_key=sk_live&limit=5",
                "status": 200,
            },
            include_fields_in_text=False,
            extra_pairs={
                "request_headers": [(b"authorization", b"Bearer req-tok"), (b"accept", b"application/json")],
                "response_headers": [(b"set-cookie", b"sid=resp-secret"), (b"x-server", b"nginx")],
            },
            extra_payloads={
                "request_body": b'{"card":"4111","password":"req-secret"}',
                "response_body": b'{"ok":true,"refresh_token":"resp-refresh-tok","note":"' + b"x" * 100 + b'"}',
            },
            max_payload_bytes=0,
            max_payload_bytes_map={"response_body": 64},
            redact_url_fields=["url"],
            redact_keys=["authorization", "cookie", "password", "token", "api_key"],
            redact_mask="******",
        )
        assert ok

    assert client.flush(3000)

    text = text_log.read_text(encoding="utf-8")
    assert "req-tok" not in text
    assert "resp-secret" not in text
    assert "req-secret" not in text
    assert "resp-refresh-tok" not in text
    assert "request_headers=" in text
    assert "response_headers=" in text
    assert "request_body=" in text
    assert "response_body=" in text
    assert "...(truncated)" in text

    rows = [json.loads(line) for line in json_log.read_text(encoding="utf-8").splitlines()]
    assert len(rows) == 1
    row = rows[0]
    assert row["url"] == "https://user:******@api.example.com/pay?api_key=******&limit=5"
    assert row["request_headers"]["authorization"] == "******"
    assert row["request_headers"]["accept"] == "application/json"
    assert row["response_headers"]["set-cookie"] == "******"
    assert row["response_headers"]["x-server"] == "nginx"
    assert row["request_body"]["password"] == "******"
    assert "resp-refresh-tok" not in str(row["response_body"])
    assert str(row["response_body"]).endswith("...(truncated)")


def test_dynamic_port_addr_file_and_restart_on_new_port(tmp_path: Path) -> None:
    """`--bind 127.0.0.1:0 --addr-file` avoids hardcoded ports and reconnects across port changes."""
    from conftest import _find_daemon_binary

    binary = _find_daemon_binary()
    log_dir = tmp_path / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    app_log = log_dir / "ephemeral.log"
    addr_file = tmp_path / "fast-logd.addr"

    def start_ephemeral_daemon() -> tuple[subprocess.Popen[bytes], str]:
        if addr_file.exists():
            addr_file.unlink()
        p = subprocess.Popen(
            [
                str(binary),
                "--bind",
                "127.0.0.1:0",
                "--addr-file",
                str(addr_file),
                "--output",
                str(log_dir / "default.log"),
                "--allowed-dir",
                str(log_dir),
                "--flush-ms",
                "10",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
        )
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            if addr_file.exists():
                content = addr_file.read_text(encoding="utf-8").strip()
                if content:
                    return p, content
            if p.poll() is not None:
                out = p.stdout.read().decode("utf-8", errors="replace") if p.stdout else ""
                raise RuntimeError(f"fast-logd exited early: {out}")
            time.sleep(0.03)
        p.kill()
        raise TimeoutError("fast-logd did not write addr-file in time")

    proc1, addr1 = start_ephemeral_daemon()
    proc2: subprocess.Popen[bytes] | None = None
    try:
        assert addr1.startswith("127.0.0.1:") and not addr1.endswith(":0")
        client = fast_logd.configure(
            addr=f"file:{addr_file}",
            console=False,
            file=app_log,
            level="INFO",
            flush_ms=10,
        )
        lg = logging.getLogger("ephemeral.test")
        lg.info("before-ephemeral-restart")
        assert client.flush(3000)
        assert "before-ephemeral-restart" in app_log.read_text(encoding="utf-8")

        proc1.terminate()
        proc1.wait(timeout=5)
        # Note: Windows `TerminateProcess` does not trigger Ctrl+C handler, so remove stale file on Windows only.
        if sys.platform != "win32":
            assert not addr_file.exists()

        proc2, addr2 = start_ephemeral_daemon()
        assert addr2.startswith("127.0.0.1:") and not addr2.endswith(":0")

        for i in range(10):
            lg.info("after-ephemeral-restart-%d", i)
            if client.flush(2000):
                break
            time.sleep(0.05)

        lg.info("after-ephemeral-restart-final")
        assert client.flush(3000)
        text = app_log.read_text(encoding="utf-8")
        assert "before-ephemeral-restart" in text
        assert "after-ephemeral-restart-final" in text
        assert client.stats()["reconnects"] >= 1
    finally:
        fast_logd.close(2000)
        for p in (proc1, proc2):
            if p is not None and p.poll() is None:
                p.terminate()
                try:
                    p.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    p.kill()


@pytest.mark.skipif(sys.platform == "win32", reason="Unix Domain Socket test for Linux/macOS")
def test_unix_domain_socket_zero_port(tmp_path: Path) -> None:
    """`--socket` / `unix://` runs with zero TCP ports, 0600 permissions, and cleans up on SIGTERM."""
    import tempfile
    from conftest import _find_daemon_binary

    binary = _find_daemon_binary()
    log_dir = tmp_path / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    app_log = log_dir / "uds.log"
    addr_file = tmp_path / "fast-logd.addr"

    # Keep socket path well under macOS SUN_LEN (104 bytes) instead of pytest's deep tmp_path.
    with tempfile.TemporaryDirectory(prefix="fl-", dir="/tmp") as sock_dir:
        sock_path = Path(sock_dir) / "d.sock"
        proc = subprocess.Popen(
            [
                str(binary),
                "--socket",
                str(sock_path),
                "--addr-file",
                str(addr_file),
                "--output",
                str(log_dir / "default.log"),
                "--allowed-dir",
                str(log_dir),
                "--flush-ms",
                "10",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
        )
        try:
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline and not (sock_path.exists() and addr_file.exists()):
                if proc.poll() is not None:
                    out = proc.stdout.read().decode("utf-8", errors="replace") if proc.stdout else ""
                    raise RuntimeError(f"fast-logd exited early: {out}")
                time.sleep(0.03)
            assert sock_path.exists()
            assert (sock_path.stat().st_mode & 0o777) == 0o600
            assert addr_file.read_text(encoding="utf-8").strip() == f"unix://{sock_path}"

            client = fast_logd.configure(
                addr=f"unix://{sock_path}",
                console=False,
                file=app_log,
                level="INFO",
                flush_ms=10,
            )
            with fast_logd.trace_context("uds-trace-1"):
                logging.getLogger("uds.demo").info("hello over unix socket")
            assert client.flush(3000)

            text = app_log.read_text(encoding="utf-8")
            assert "trace=uds-trace-1" in text
            assert "hello over unix socket" in text
            fast_logd.close(2000)
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=5)

        assert not sock_path.exists()
        assert not addr_file.exists()


def test_trace_and_success_dedicated_methods(daemon: DaemonHandle) -> None:
    """Dedicated `trace()` and `success()` work on both `FastLogger` and `LogClient`."""
    text_log = daemon.log_dir / "trace_success.log"
    json_log = daemon.log_dir / "trace_success.jsonl"

    client = fast_logd.configure(addr=daemon.addr, console=False)
    fast_logd.add_file(text_log, level="TRACE")
    fast_logd.add_file(json_log, level="SUCCESS", serialize=True)

    lg = logging.getLogger("levels.custom")
    assert isinstance(lg, fast_logd.FastLogger)
    trace_line = inspect.currentframe().f_lineno + 1  # type: ignore[union-attr]
    lg.trace("fine-grained step=%d", 1)
    success_line = inspect.currentframe().f_lineno + 1  # type: ignore[union-attr]
    lg.success("order=%d settled", 99)
    # Fallback stdlib `_log()` path via `extra=` preserves TRACE / SUCCESS level names.
    lg.trace("fallback-trace", extra={"k": "v"})
    lg.success("fallback-success", extra={"k": "v"})

    # Direct `LogClient` structured helpers.
    client.trace("client-trace", step=2)
    client.success("client-success", amount=88.5)

    assert client.flush(3000)

    text = text_log.read_text(encoding="utf-8")
    assert f"TRACE    | pid=" in text and f"levels.custom:{trace_line} - fine-grained step=1" in text
    assert f"SUCCESS  | pid=" in text and f"levels.custom:{success_line} - order=99 settled" in text
    assert "TRACE    |" in text and "fallback-trace" in text
    assert "SUCCESS  |" in text and "fallback-success" in text
    assert "client-trace step=2" in text
    assert "client-success amount=88.5" in text

    rows = [json.loads(line) for line in json_log.read_text(encoding="utf-8").splitlines()]
    msgs = {r["msg"]: r for r in rows}
    # TRACE (5) and INFO (20) are filtered out by SUCCESS (25) sink.
    assert "fine-grained step=1" not in msgs
    assert "fallback-trace" not in msgs
    assert "client-trace" not in msgs
    assert msgs["order=99 settled"]["level"] == "SUCCESS"
    assert msgs["order=99 settled"]["line"] == success_line
    assert msgs["fallback-success"]["level"] == "SUCCESS"
    assert msgs["client-success"]["level"] == "SUCCESS"
    assert msgs["client-success"]["amount"] == 88.5


def test_run_subcommand_injects_addr_and_flushes_logs(tmp_path: Path) -> None:
    """`fast-logd run -- <cmd>` injects `FAST_LOGD_ADDR`, flushes logs, and propagates exit code."""
    from conftest import _find_daemon_binary

    binary = _find_daemon_binary()
    log_dir = tmp_path / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    app_log = log_dir / "wrapped.log"

    child_code = (
        "import logging, os, sys, fast_logd; "
        "addr = os.environ['FAST_LOGD_ADDR']; "
        "assert addr.startswith('127.0.0.1:') if sys.platform == 'win32' else addr.startswith('unix://'), addr; "
        f"fast_logd.configure(console=False, file={str(app_log)!r}, flush_ms=10); "
        "logging.getLogger('wrap.demo').info('hello-from-run-wrapper'); "
        "assert fast_logd.close(3000)"
    )
    res = subprocess.run(
        [
            str(binary),
            "run",
            "--output",
            str(log_dir / "default.log"),
            "--allowed-dir",
            str(log_dir),
            "--flush-ms",
            "10",
            "--",
            sys.executable,
            "-c",
            child_code,
        ],
        capture_output=True,
        text=True,
        timeout=20,
        check=False,
    )
    assert res.returncode == 0, res.stderr
    assert "hello-from-run-wrapper" in app_log.read_text(encoding="utf-8")

    # Non-zero exit code from the child command must be propagated verbatim.
    fail_res = subprocess.run(
        [
            str(binary),
            "run",
            "--output",
            str(log_dir / "default.log"),
            "--allowed-dir",
            str(log_dir),
            "--",
            sys.executable,
            "-c",
            "raise SystemExit(7)",
        ],
        capture_output=True,
        text=True,
        timeout=20,
        check=False,
    )
    assert fail_res.returncode == 7, fail_res.stderr


def test_parent_pid_watchdog_shuts_down_daemon(tmp_path: Path) -> None:
    """`--parent-pid` shuts down `fast-logd` cleanly once its parent process exits."""
    from conftest import _find_daemon_binary

    binary = _find_daemon_binary()
    log_dir = tmp_path / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    addr_file = tmp_path / "watchdog.addr"
    pid_file = tmp_path / "daemon.pid"

    launcher = (
        "import os, subprocess, time; from pathlib import Path; "
        f"addr_file = Path({str(addr_file)!r}); "
        f"pid_file = Path({str(pid_file)!r}); "
        "p = subprocess.Popen(["
        f"{str(binary)!r}, '--bind', '127.0.0.1:0', "
        "'--addr-file', str(addr_file), "
        f"'--output', {str(log_dir / 'default.log')!r}, "
        "'--parent-pid', str(os.getpid())"
        "], stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, close_fds=True); "
        "deadline = time.monotonic() + 5.0; "
        "exec('while time.monotonic() < deadline and not addr_file.exists(): time.sleep(0.02)'); "
        "assert addr_file.exists(); "
        "pid_file.write_text(str(p.pid), encoding='utf-8')"
    )
    res = subprocess.run(
        [sys.executable, "-c", launcher],
        capture_output=True,
        text=True,
        timeout=15,
        check=False,
    )
    assert res.returncode == 0, res.stderr
    daemon_pid = int(pid_file.read_text(encoding="utf-8").strip())

    def _pid_alive(pid: int) -> bool:
        if os.name == "nt":
            import ctypes

            kernel32 = ctypes.windll.kernel32  # type: ignore[attr-defined]
            handle = kernel32.OpenProcess(0x00100000, False, pid)  # SYNCHRONIZE
            if not handle:
                return False
            try:
                return kernel32.WaitForSingleObject(handle, 0) == 0x102  # WAIT_TIMEOUT
            finally:
                kernel32.CloseHandle(handle)
        try:
            os.kill(pid, 0)
            return True
        except ProcessLookupError:
            return False

    try:
        deadline = time.monotonic() + 6.0
        while time.monotonic() < deadline and _pid_alive(daemon_pid):
            time.sleep(0.05)
        assert not _pid_alive(daemon_pid), f"daemon pid {daemon_pid} did not exit after parent"
    finally:
        if _pid_alive(daemon_pid):
            try:
                os.kill(daemon_pid, 15)
            except OSError:
                pass


def test_auto_spawn_reuses_single_daemon_and_cleans_up(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """`auto_spawn=True` spawns one shared daemon, skips console-only, and cleans up on parent exit."""
    from fast_logd.daemon import _probe_endpoint

    log_dir = tmp_path / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    app_log = log_dir / "auto.log"
    addr_file = tmp_path / "auto_addr.txt"

    # Console-only mode must NOT invoke `ensure_daemon`.
    monkeypatch.delenv("FAST_LOGD_ADDR", raising=False)
    monkeypatch.setattr(
        "fast_logd.daemon.ensure_daemon",
        lambda *a, **kw: (_ for _ in ()).throw(AssertionError("should not spawn for console-only")),
    )
    fast_logd.configure(console=True, file=None, error_file=None, auto_spawn=True)
    fast_logd.close(1000)

    helper = (
        "import logging, fast_logd; from pathlib import Path; "
        f"log_dir = Path({str(log_dir)!r}); "
        f"app_log = Path({str(app_log)!r}); "
        "env_removed = __import__('os').environ.pop('FAST_LOGD_ADDR', None); "
        "c = fast_logd.configure(console=False, file=app_log, auto_spawn=True, flush_ms=10); "
        "addr = fast_logd.default_auto_spawn_addr(log_dir); "
        "addr2 = fast_logd.ensure_daemon(addr, allowed_dirs=[log_dir], runtime_dir=log_dir); "
        "assert addr2 == addr, f'{addr2!r} != {addr!r}'; "
        "logging.getLogger('auto.demo').info('auto-spawn-ok'); "
        "assert c.flush(3000); "
        f"Path({str(addr_file)!r}).write_text(addr, encoding='utf-8'); "
        "assert fast_logd.close(3000)"
    )
    res = subprocess.run(
        [sys.executable, "-c", helper],
        capture_output=True,
        text=True,
        timeout=20,
        check=False,
    )
    assert res.returncode == 0, res.stderr
    assert "auto-spawn-ok" in app_log.read_text(encoding="utf-8")

    spawned_addr = addr_file.read_text(encoding="utf-8").strip()
    deadline = time.monotonic() + 6.0
    while time.monotonic() < deadline and _probe_endpoint(spawned_addr):
        time.sleep(0.05)
    assert not _probe_endpoint(spawned_addr), f"auto-spawned daemon still reachable at {spawned_addr}"


def test_log_client_structured_early_filter_fast_path(daemon: DaemonHandle) -> None:
    """`LogClient.debug/info` short-circuit cleanly on level and `logger`/`logger_name` filters."""
    out_log = daemon.log_dir / "structured_filter.log"
    client = fast_logd.configure(
        addr=daemon.addr,
        console=False,
        file=out_log,
        level="INFO",
        filters=["noisy"],
    )

    assert client.trace("skip-trace", step=1) is False
    assert client.debug("skip-debug", step=2) is False
    assert client.info("skip-noisy", logger_name="noisy.sub", step=3) is False
    assert client.info("skip-last-wins", logger="ok.sub", logger_name="noisy.sub", step=4) is False
    assert client.info("keep-last-wins", logger="noisy.sub", logger_name="ok.sub", step=5) is True

    st = client.stats()
    assert st["filtered"] == 4
    assert st["enqueued"] == 1
    assert client.flush(3000)

    text = out_log.read_text(encoding="utf-8")
    assert "skip-trace" not in text
    assert "skip-debug" not in text
    assert "skip-noisy" not in text
    assert "skip-last-wins" not in text
    assert "keep-last-wins step=5" in text


def test_redactor_and_client_default_redact_config(daemon: DaemonHandle) -> None:
    """Reusable `Redactor` and `client.set_redact_config()` cache lowercased keys & masks."""
    json_log = daemon.log_dir / "redactor.jsonl"
    client = fast_logd.configure(addr=daemon.addr, console=False)
    fast_logd.add_file(json_log, level="INFO", serialize=True)

    red = fast_logd.Redactor(["API_Key", "Password", "Authorization", ""], mask="***")
    assert red.keys == ["api_key", "password", "authorization"]
    assert red.mask == "***"
    assert (
        red.redact_url("https://u:pw@api.example.com/v1?API_KEY=sk_1&ok=1")
        == "https://u:***@api.example.com/v1?API_KEY=***&ok=1"
    )
    assert '"Password":"***"' in red.redact_json(b'{"user":"a","Password":"secret"}')

    # Verify >= 512B detach branch produces identical output as short inline branch.
    long_url = "https://api.example.com/v1?" + ("a=1&" * 160) + "api_key=long_secret"
    assert len(long_url) >= 512
    assert "long_secret" not in red.redact_url(long_url)
    assert "api_key=***" in red.redact_url(long_url)
    assert "long_secret" not in fast_logd.redact_url(long_url, ["API_KEY"], "***")

    # 1) Explicit `redactor=` on `emit_event`.
    assert client.emit_event(
        20,
        "INFO",
        "http.client",
        "explicit-redactor",
        fields={"url": "https://ex.com?api_key=k1&ok=1", "ok": True, "n": 42, "f": 1.5, "nil": None},
        raw_pairs=[(b"Authorization", b"Bearer secret")],
        redact_url_fields=("url",),
        redactor=red,
    )

    # 2) Cached client default config used when `redact_keys=None` and `redactor=None`.
    client.set_redact_config(["Token", "Secret"], mask="###")
    assert client.redact_url("https://ex.com?token=t99&a=1") == "https://ex.com?token=###&a=1"
    assert client.emit_event(
        20,
        "INFO",
        "http.client",
        "default-config",
        fields={"token": "t-secret", "url": "https://ex.com?secret=s1"},
        redact_url_fields=("url",),
    )

    # 3) Explicit `redact_keys=[]` overrides client default config.
    assert client.emit_event(
        20,
        "INFO",
        "http.client",
        "override-empty",
        fields={"token": "visible-tok"},
        redact_keys=[],
    )

    # Clearing default config restores no-redaction behavior.
    client.set_redact_config(None)
    assert client.redact_url("https://ex.com?token=t99") == "https://ex.com?token=t99"

    assert client.flush(3000)
    rows = {json.loads(line)["msg"]: json.loads(line) for line in json_log.read_text(encoding="utf-8").splitlines()}

    r1 = rows["explicit-redactor"]
    assert r1["url"] == "https://ex.com?api_key=***&ok=1"
    assert r1["headers"]["Authorization"] == "***"
    assert r1["ok"] is True and r1["n"] == 42 and r1["f"] == 1.5 and r1["nil"] is None

    r2 = rows["default-config"]
    assert r2["token"] == "###"
    assert r2["url"] == "https://ex.com?secret=###"

    r3 = rows["override-empty"]
    assert r3["token"] == "visible-tok"


def test_dict_config_does_not_close_shared_log_client(daemon: DaemonHandle) -> None:
    """`logging.config.dictConfig()` calls `InterceptHandler.close()` and must NOT kill `LogClient`."""
    import logging.config

    json_log = daemon.log_dir / "dictconfig_survives.jsonl"
    client = fast_logd.configure(
        addr=daemon.addr,
        console=False,
        file=json_log,
        serialize=True,
    )
    assert client.emit_event(20, "INFO", "asgi.access", "before-dictconfig", trace_id="t1")

    # Simulate Uvicorn / Gunicorn / Django / Flask calling `dictConfig()` after `configure()`.
    logging.config.dictConfig(
        {
            "version": 1,
            "disable_existing_loggers": False,
            "handlers": {"null": {"class": "logging.NullHandler"}},
            "root": {"level": "INFO", "handlers": ["null"]},
        }
    )

    assert client.emit_event(20, "INFO", "asgi.access", "after-dictconfig", trace_id="t2")
    assert client.flush(3000)

    st = client.stats()
    assert st["enqueued"] == 2
    assert st["dropped"] == 0

    msgs = [json.loads(line)["msg"] for line in json_log.read_text(encoding="utf-8").splitlines()]
    assert msgs == ["before-dictconfig", "after-dictconfig"]


def test_has_structured_sink_and_emit_event_fields_short_circuit(daemon: DaemonHandle) -> None:
    """`has_structured_sink` / `needs_event_fields` flip dynamically on new sinks."""
    text_log = daemon.log_dir / "plain.log"
    extra_tpl_log = daemon.log_dir / "extra_tpl.log"
    json_log = daemon.log_dir / "struct.jsonl"

    client = fast_logd.configure(addr=daemon.addr, console=False)
    # Zero sinks registered yet -> JSON fallback -> both True.
    assert client.has_structured_sink is True
    assert client.needs_event_fields is True

    # Adding a plain text sink drops both to False.
    fast_logd.add_file(text_log, level="INFO")
    assert client.has_structured_sink is False
    assert client.needs_event_fields is False
    assert client.emit_event(
        20,
        "INFO",
        "http.client",
        "text-only-event",
        fields={"method": "GET", "status": 200},
        include_fields_in_text=False,
    )

    # Custom text template referencing `{extra[method]}` flips `needs_event_fields` only.
    fast_logd.add_file(
        extra_tpl_log,
        level="INFO",
        format="{level} {extra[method]} - {message}",
    )
    assert client.has_structured_sink is False
    assert client.needs_event_fields is True
    assert client.emit_event(
        20,
        "INFO",
        "http.client",
        "tpl-event",
        fields={"method": "POST", "status": 201},
        include_fields_in_text=False,
    )

    # Adding a JSONL sink flips `has_structured_sink` to True dynamically.
    fast_logd.add_file(json_log, level="INFO", serialize=True)
    assert client.has_structured_sink is True
    assert client.needs_event_fields is True
    assert client.emit_event(
        20,
        "INFO",
        "http.client",
        "json-event",
        fields={"method": "DELETE", "status": 204},
        include_fields_in_text=False,
    )

    assert client.flush(3000)
    assert "text-only-event" in text_log.read_text(encoding="utf-8")
    assert "method=" not in text_log.read_text(encoding="utf-8")
    assert "INFO POST - tpl-event" in extra_tpl_log.read_text(encoding="utf-8")
    rows = [json.loads(line) for line in json_log.read_text(encoding="utf-8").splitlines()]
    json_ev = next(r for r in rows if r["msg"] == "json-event")
    assert json_ev["method"] == "DELETE"
    assert json_ev["status"] == 204
