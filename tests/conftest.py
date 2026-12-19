from __future__ import annotations

import os
import shutil
import socket
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Iterator

import pytest

import fast_logd


@dataclass
class DaemonHandle:
    addr: str
    log_dir: Path
    default_log: Path
    proc: subprocess.Popen[bytes]


def _find_daemon_binary() -> Path:
    exe_name = "fast-logd.exe" if os.name == "nt" else "fast-logd"
    candidates = [
        Path(sys.executable).parent / exe_name,
        Path(__file__).resolve().parent.parent / "target" / "release" / exe_name,
        Path(__file__).resolve().parent.parent / "target" / "debug" / exe_name,
    ]
    for cand in candidates:
        if cand.is_file():
            return cand
    found = shutil.which("fast-logd")
    if found:
        return Path(found)
    raise FileNotFoundError(
        "fast-logd daemon binary not found. Build with `cargo build --release -p fast-logd` "
        "or install a wheel containing the bundled binary."
    )


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _wait_tcp(addr: str, timeout: float = 5.0) -> None:
    host, port_s = addr.rsplit(":", 1)
    port = int(port_s)
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection((host, port), timeout=0.1):
                return
        except OSError:
            time.sleep(0.03)
    raise TimeoutError(f"fast-logd did not become ready on {addr} within {timeout}s")


@pytest.fixture
def daemon(tmp_path: Path) -> Iterator[DaemonHandle]:
    """Start an isolated `fast-logd` daemon restricted to `tmp_path/logs`."""
    binary = _find_daemon_binary()
    log_dir = tmp_path / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    default_log = log_dir / "default.log"
    port = _free_port()
    addr = f"127.0.0.1:{port}"

    proc = subprocess.Popen(
        [
            str(binary),
            "--bind",
            addr,
            "--output",
            str(default_log),
            "--allowed-dir",
            str(log_dir),
            "--flush-ms",
            "10",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
    )
    try:
        _wait_tcp(addr)
        yield DaemonHandle(addr=addr, log_dir=log_dir, default_log=default_log, proc=proc)
    finally:
        fast_logd.close(2000)
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)
