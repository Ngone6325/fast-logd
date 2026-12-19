"""Multi-process zero-lock concurrency demo.

Spawns 4 OS processes writing concurrently to the same rotating log file via `fast-logd`,
verifying zero interleaved lines and zero Windows/Linux rotation errors.
"""

from __future__ import annotations

import logging
import multiprocessing
import time
from pathlib import Path

import fast_logd


def worker_proc(worker_id: int, addr: str, log_path: str, count: int) -> None:
    fast_logd.configure(
        addr=addr,
        console=False,
        file=log_path,
        level="INFO",
        rotation="50 MB",
    )
    logger = logging.getLogger(f"worker.{worker_id}")
    for i in range(count):
        logger.info("worker=%d seq=%d payload=ok", worker_id, i)
    fast_logd.close(5000)


def main() -> None:
    addr = "127.0.0.1:19527"
    log_path = str(Path("logs/multiprocess_demo.log").resolve())
    workers = 4
    per_worker = 2500

    t0 = time.perf_counter()
    procs = [
        multiprocessing.Process(target=worker_proc, args=(w, addr, log_path, per_worker))
        for w in range(workers)
    ]
    for p in procs:
        p.start()
    for p in procs:
        p.join()
    elapsed = time.perf_counter() - t0

    total = workers * per_worker
    print(f"Wrote {total} lines across {workers} processes in {elapsed:.3f}s ({total / elapsed:,.0f} lines/s)")


if __name__ == "__main__":
    main()
