"""Zero-YAML quickstart example for fast-logd.

Start the daemon first (in another terminal):
    fast-logd --bind 127.0.0.1:19527 --output logs/default.log --allowed-dir logs

Then run this script:
    python examples/quickstart.py
"""

from __future__ import annotations

import logging
import fast_logd


def main() -> None:
    # One-line pure Python setup — no config file required!
    client = fast_logd.configure(
        file="logs/app.log",
        error_file="logs/error.log",
        console=True,
        level="INFO",
        colorize=True,
        rotation="100 MB, 00:00",
        retention="7 days",
        compression="gz",
    )

    # Optionally add an extra JSONL sink for log shippers (ELK / Loki / Vector).
    fast_logd.add_file("logs/events.jsonl", level="INFO", serialize=True)

    # Standard library logging works out of the box with exact C-API line numbers.
    logger = logging.getLogger("demo.orders")
    logger.info("service started")

    # Bind a trace ID for the current async task / thread.
    with fast_logd.trace_context() as tid:
        logger.info("processing order_id=%d", 1001)
        client.info("order_paid", order_id=1001, amount=99.5)
        try:
            _ = 1 / 0
        except ZeroDivisionError:
            logger.exception("billing calculation failed (trace=%s)", tid)

    fast_logd.flush()
    print("client stats:", fast_logd.stats())
    fast_logd.close()


if __name__ == "__main__":
    main()
