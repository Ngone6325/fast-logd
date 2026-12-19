"""Multi-worker FastAPI integration example (zero file lock contention).

1. Start fast-logd daemon:
    fast-logd --bind 127.0.0.1:19527 --output logs/default.log --allowed-dir logs

2. Run FastAPI with multiple workers:
    uvicorn examples.fastapi_app:app --workers 4 --no-access-log
"""

from __future__ import annotations

import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request

import fast_logd

logger = logging.getLogger("api.orders")


@asynccontextmanager
async def lifespan(_app: FastAPI):
    fast_logd.configure(
        console=True,
        file="logs/api.log",
        error_file="logs/api_error.log",
        level="INFO",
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
    incoming = request.headers.get("x-request-id") or fast_logd.next_trace_id()
    with fast_logd.trace_context(incoming):
        response = await call_next(request)
        response.headers["x-request-id"] = incoming
        return response


@app.get("/orders/{order_id}")
async def get_order(order_id: int):
    logger.info("fetched order_id=%d", order_id)
    return {"order_id": order_id, "trace_id": fast_logd.get_trace_id()}
