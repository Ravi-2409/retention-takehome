"""Webhook endpoint. It does one thing: commit the raw body, then acknowledge.

Validation and deduplication happen in derive, so a bug there can be fixed and replayed.
A bug here would lose data for good, which is why there is so little code here.
"""
import logging
from contextlib import asynccontextmanager

import psycopg
from fastapi import FastAPI, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import JSONResponse
from psycopg_pool import ConnectionPool

from . import db
from .validate import parse

log = logging.getLogger("retention.ingest")


@asynccontextmanager
async def lifespan(app):
    db.init_schema()
    # check_connection swaps out connections that died, e.g. after a Postgres restart
    with ConnectionPool(db.database_url(), min_size=1, max_size=8, timeout=10,
                        check=ConnectionPool.check_connection) as pool:
        app.state.pool = pool
        yield


app = FastAPI(lifespan=lifespan)


def store(pool, body: bytes) -> int:
    with pool.connection() as conn:  # commits on exit, so returning means it is durable
        return conn.execute("INSERT INTO raw_deliveries (body) VALUES (%s) RETURNING raw_id",
                            (body,)).fetchone()[0]


@app.post("/webhook")
async def webhook(request: Request):
    body = await request.body()
    try:
        raw_id = await run_in_threadpool(store, request.app.state.pool, body)
    except psycopg.Error:
        log.exception("could not store a delivery")
        return JSONResponse({"status": "not_stored"}, status_code=503)  # tells the sender to retry
    # Malformed bodies also get a 200: we have the delivery, and a retry of the same bytes
    # cannot fix it. The verdict is only a hint for the caller; derive makes its own.
    _, reason = parse(body)
    return {"status": "stored", "raw_id": raw_id, "valid": reason is None, "reason": reason}
