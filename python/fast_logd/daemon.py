"""Cross-platform embedded `fast-logd` daemon discovery and lifecycle management."""

from __future__ import annotations

import hashlib
import multiprocessing
import os
import shutil
import socket
import subprocess
import sys
import sysconfig
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator, Optional, Sequence, Union

PathLike = Union[str, Path]


def _daemon_exe_name() -> str:
    return "fast-logd.exe" if os.name == "nt" else "fast-logd"


def find_daemon_binary(explicit: Optional[PathLike] = None) -> Path:
    """Locate the bundled or PATH-installed `fast-logd` daemon binary."""
    if explicit is not None:
        candidate = Path(explicit).expanduser().resolve()
        if candidate.is_file():
            return candidate
        raise FileNotFoundError(f"fast-logd binary not found at: {candidate}")

    exe_name = _daemon_exe_name()
    candidates: list[Path] = [
        Path(sys.executable).parent / exe_name,
        Path(sys.executable).resolve().parent / exe_name,
    ]
    scripts_dir = sysconfig.get_path("scripts")
    if scripts_dir:
        candidates.append(Path(scripts_dir) / exe_name)

    for candidate in candidates:
        if candidate.is_file():
            return candidate

    which = shutil.which("fast-logd") or shutil.which(exe_name)
    if which:
        return Path(which)

    raise FileNotFoundError(
        "Could not locate the `fast-logd` daemon binary next to the current Python "
        "interpreter or on PATH. Reinstall `fast-logd` or pass `binary=` explicitly."
    )


def default_auto_spawn_addr(runtime_dir: PathLike) -> str:
    """Return a platform-appropriate default endpoint for an auto-spawned daemon.

    - Linux/macOS: short `/tmp/fast-logd-<uid>-<hash>.sock` Unix Domain Socket (avoids
      macOS `SUN_LEN` limits, avoids TCP ports, and works even when `logs/` is on a
      mounted filesystem that does not support sockets).
    - Windows: `file:<runtime_dir>/fast-logd.addr` atomic pointer backed by `127.0.0.1:0`.
    """
    resolved = Path(runtime_dir).expanduser().resolve()
    if os.name == "posix":
        uid = os.getuid() if hasattr(os, "getuid") else 0
        digest = hashlib.sha1(str(resolved).encode("utf-8")).hexdigest()[:12]
        base = Path("/tmp") if Path("/tmp").is_dir() else Path(tempfile.gettempdir())
        sock = base / f"fast-logd-{uid}-{digest}.sock"
        return f"unix://{sock.as_posix()}"
    addr_file = resolved / "fast-logd.addr"
    return f"file:{addr_file.as_posix()}"


def _normalize_endpoint(addr: str) -> str:
    trimmed = addr.strip()
    if trimmed.startswith("unix://"):
        raw = trimmed[len("unix://") :]
        # Preserve symlinked prefixes like `/tmp` on macOS (avoids turning `/tmp` into
        # `/private/tmp`, which wastes 8 bytes of SUN_LEN and mismatches the caller's string).
        return f"unix://{Path(os.path.abspath(os.path.expanduser(raw))).as_posix()}"
    if trimmed.startswith("file:"):
        raw = trimmed[len("file:") :]
        return f"file:{Path(raw).expanduser().resolve().as_posix()}"
    return trimmed


def _parse_tcp_addr(addr: str) -> tuple[str, int]:
    if addr.startswith("["):
        end = addr.find("]")
        if end == -1 or end + 1 >= len(addr) or addr[end + 1] != ":":
            raise ValueError(f"invalid IPv6 endpoint: {addr!r}")
        host = addr[1:end]
        port = int(addr[end + 2 :])
        return host, port
    host, sep, port_str = addr.rpartition(":")
    if not sep or not host:
        raise ValueError(f"invalid TCP endpoint (expected host:port): {addr!r}")
    return host, int(port_str)


def _probe_endpoint(addr: str, timeout: float = 0.25) -> bool:
    try:
        target = _normalize_endpoint(addr)
        if target.startswith("file:"):
            addr_path = Path(target[len("file:") :])
            if not addr_path.is_file():
                return False
            content = addr_path.read_text(encoding="utf-8").strip()
            if not content or content.startswith("file:"):
                return False
            return _probe_endpoint(content, timeout=timeout)

        if target.startswith("unix://"):
            if not hasattr(socket, "AF_UNIX"):
                return False
            sock_path = target[len("unix://") :]
            sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            try:
                sock.settimeout(timeout)
                sock.connect(sock_path)
                return True
            finally:
                sock.close()

        host, port = _parse_tcp_addr(target)
        if port <= 0:
            return False
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except (OSError, ValueError):
        return False


def _lock_path_for(addr: str, runtime_dir: Path) -> Path:
    if addr.startswith("file:"):
        target = Path(addr[len("file:") :])
        return target.with_name(f"{target.name}.lock")
    if addr.startswith("unix://"):
        target = Path(addr[len("unix://") :])
        return target.with_name(f"{target.name}.lock")
    digest = hashlib.sha1(addr.encode("utf-8")).hexdigest()[:12]
    if os.name == "posix" and Path("/tmp").is_dir():
        uid = os.getuid() if hasattr(os, "getuid") else 0
        return Path("/tmp") / f"fast-logd-tcp-{uid}-{digest}.lock"
    return runtime_dir / f".fast-logd-tcp-{digest}.lock"


@contextmanager
def _file_lock(lock_path: Path, timeout: float = 10.0) -> Iterator[None]:
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    fp = open(lock_path, "a+b")
    try:
        if os.name == "nt":
            import msvcrt

            fp.seek(0, os.SEEK_END)
            if fp.tell() == 0:
                fp.write(b"0")
                fp.flush()
            deadline = time.monotonic() + timeout
            while True:
                fp.seek(0)
                try:
                    msvcrt.locking(fp.fileno(), msvcrt.LK_NBLCK, 1)
                    break
                except OSError:
                    if time.monotonic() >= deadline:
                        raise TimeoutError(
                            f"timed out acquiring fast-logd spawn lock: {lock_path}"
                        )
                    time.sleep(0.02)
            try:
                yield
            finally:
                try:
                    fp.seek(0)
                    msvcrt.locking(fp.fileno(), msvcrt.LK_UNLCK, 1)
                except OSError:
                    pass
        else:
            import fcntl

            deadline = time.monotonic() + timeout
            while True:
                try:
                    fcntl.flock(fp.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    if time.monotonic() >= deadline:
                        raise TimeoutError(
                            f"timed out acquiring fast-logd spawn lock: {lock_path}"
                        )
                    time.sleep(0.02)
            try:
                yield
            finally:
                try:
                    fcntl.flock(fp.fileno(), fcntl.LOCK_UN)
                except OSError:
                    pass
    finally:
        fp.close()


def _default_parent_pid() -> int:
    """Choose the supervisor PID for `--parent-pid`.

    Under `uvicorn --workers N` / `uvicorn --reload`, child workers return the
    supervisor via `multiprocessing.parent_process()`. Using that PID lets worker
    reloads reuse the same daemon and stops the daemon cleanly when the supervisor exits.
    Standalone scripts fall back to `os.getpid()` so we never attach to an interactive shell.
    """
    parent = multiprocessing.parent_process()
    if parent is not None and parent.pid:
        return int(parent.pid)
    return os.getpid()


def ensure_daemon(
    addr: Optional[str] = None,
    *,
    allowed_dirs: Optional[Sequence[PathLike]] = None,
    default_output: Optional[PathLike] = None,
    runtime_dir: Optional[PathLike] = None,
    socket_mode: str = "0600",
    parent_pid: Optional[int] = None,
    startup_timeout: float = 5.0,
    binary: Optional[PathLike] = None,
) -> str:
    """Ensure a `fast-logd` daemon is reachable at `addr`, spawning one if needed.

    Safe across concurrent workers (double-checked cross-platform file lock). By default
    the spawned daemon watches its supervisor PID (`--parent-pid`) and shuts down cleanly
    once the host/supervisor exits. Pass `parent_pid=0` to disable the watchdog.
    """
    rt_dir = Path(runtime_dir).expanduser().resolve() if runtime_dir is not None else (Path.cwd() / "logs").resolve()
    raw_addr = addr or os.getenv("FAST_LOGD_ADDR") or default_auto_spawn_addr(rt_dir)
    target_addr = _normalize_endpoint(raw_addr)

    if not target_addr.startswith(("file:", "unix://")):
        _, port = _parse_tcp_addr(target_addr)
        if port == 0:
            raise ValueError(
                "ensure_daemon() cannot use ephemeral port 0 directly; pass a `file:<path>` "
                "pointer address (e.g. `default_auto_spawn_addr(runtime_dir)`) instead."
            )

    if _probe_endpoint(target_addr):
        return target_addr

    lock_path = _lock_path_for(target_addr, rt_dir)
    with _file_lock(lock_path, timeout=max(startup_timeout + 5.0, 10.0)):
        if _probe_endpoint(target_addr):
            return target_addr

        exe = find_daemon_binary(binary)
        cmd: list[str] = [str(exe)]

        if target_addr.startswith("file:"):
            addr_file = Path(target_addr[len("file:") :])
            addr_file.parent.mkdir(parents=True, exist_ok=True)
            try:
                addr_file.unlink(missing_ok=True)
            except OSError:
                pass
            cmd.extend(["--bind", "127.0.0.1:0", "--addr-file", str(addr_file)])
        elif target_addr.startswith("unix://"):
            sock_path = Path(target_addr[len("unix://") :])
            sock_path.parent.mkdir(parents=True, exist_ok=True)
            cmd.extend(["--socket", str(sock_path), "--socket-mode", socket_mode])
        else:
            cmd.extend(["--bind", target_addr])

        out_path = (
            Path(default_output).expanduser().resolve()
            if default_output is not None
            else rt_dir / ".fast-logd-default.log"
        )
        out_path.parent.mkdir(parents=True, exist_ok=True)
        cmd.extend(["--output", str(out_path)])

        for d in allowed_dirs or ():
            cmd.extend(["--allowed-dir", str(Path(d).expanduser().resolve())])

        resolved_ppid = _default_parent_pid() if parent_pid is None else int(parent_pid)
        if resolved_ppid > 0:
            cmd.extend(["--parent-pid", str(resolved_ppid)])

        popen_kwargs: dict[str, object] = {
            "stdin": subprocess.DEVNULL,
            "stdout": subprocess.DEVNULL,
            "close_fds": True,
        }
        if os.name == "nt":
            popen_kwargs["creationflags"] = (
                getattr(subprocess, "CREATE_NO_WINDOW", 0)
                | getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)
            )
        else:
            popen_kwargs["start_new_session"] = True

        err_fp = tempfile.TemporaryFile()
        try:
            proc = subprocess.Popen(cmd, stderr=err_fp, **popen_kwargs)  # type: ignore[arg-type]
            deadline = time.monotonic() + startup_timeout
            while time.monotonic() < deadline:
                rc = proc.poll()
                if rc is not None:
                    err_fp.seek(0)
                    detail = err_fp.read().decode("utf-8", errors="replace").strip()
                    raise RuntimeError(
                        f"fast-logd exited early with code {rc}"
                        + (f": {detail}" if detail else "")
                    )
                if _probe_endpoint(target_addr):
                    return target_addr
                time.sleep(0.025)

            err_detail = ""
            try:
                proc.terminate()
                proc.wait(timeout=1.0)
            except Exception:
                try:
                    proc.kill()
                except Exception:
                    pass
            try:
                err_fp.seek(0)
                err_detail = err_fp.read().decode("utf-8", errors="replace").strip()
            except Exception:
                pass
            raise TimeoutError(
                f"fast-logd did not become ready at {target_addr} within {startup_timeout}s"
                + (f": {err_detail}" if err_detail else "")
            )
        finally:
            err_fp.close()
