"""Tests run against real Postgres, in a separate <dbname>_test database, never your data."""
import json
import os
import threading
import time
import urllib.error
import urllib.request

import psycopg
import pytest
import uvicorn
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from retention import db

MAIN_URL = db.database_url()
TEST_DB = conninfo_to_dict(MAIN_URL)["dbname"] + "_test"
os.environ["DATABASE_URL"] = make_conninfo(MAIN_URL, dbname=TEST_DB)


@pytest.fixture(scope="session", autouse=True)
def test_database():
    with psycopg.connect(MAIN_URL, autocommit=True) as conn:
        conn.execute(f'DROP DATABASE IF EXISTS "{TEST_DB}" WITH (FORCE)')
        conn.execute(f'CREATE DATABASE "{TEST_DB}"')


@pytest.fixture(autouse=True)
def empty_schema(test_database):
    db.reset()


@pytest.fixture(scope="session")
def server(test_database):
    """The real app on a real socket, so concurrent requests are really concurrent."""
    srv = uvicorn.Server(uvicorn.Config("retention.ingest:app", port=0, log_level="error"))
    thread = threading.Thread(target=srv.run, daemon=True)
    thread.start()
    while not srv.started:
        assert thread.is_alive(), "server failed to start"
        time.sleep(0.02)
    yield "http://127.0.0.1:%d/webhook" % srv.servers[0].sockets[0].getsockname()[1]
    srv.should_exit = True
    thread.join(10)


def post(url, body: bytes):
    """POST raw bytes; returns (status, parsed response)."""
    req = urllib.request.Request(url, data=body, headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return resp.status, json.loads(resp.read())
    except urllib.error.HTTPError as err:
        return err.code, json.loads(err.read())


def event(event_id, order_id="o1", at="2026-04-10T10:00:00Z", amount=500, type="order_placed",
          brand="brand_01", customer="c1"):
    return {"event_id": event_id, "brand_id": brand, "customer_id": customer, "type": type,
            "occurred_at": at, "payload": {"order_id": order_id, "amount": amount, "currency": "INR"}}


def refund(event_id, order_id="o1", **kw):
    return event(event_id, order_id, type="order_refunded", **kw)


def land(*bodies):
    """Append deliveries straight into raw, in order, when HTTP is not what is being tested."""
    with db.connect() as conn:
        for b in bodies:
            b = json.dumps(b) if isinstance(b, dict) else b
            conn.execute("INSERT INTO raw_deliveries (body) VALUES (%s)",
                         (b.encode() if isinstance(b, str) else b,))


def query(sql):
    with db.connect() as conn:
        return conn.execute(sql).fetchall()
