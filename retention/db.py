"""Connection settings and schema management."""
import os
from pathlib import Path

import psycopg

DEFAULT_URL = "postgresql://retention:retention@localhost:5433/retention"
SCHEMA_SQL = Path(__file__).with_name("schema.sql")
SCHEMA_LOCK, DERIVE_LOCK = 7001, 7002  # advisory lock keys


def database_url():
    return os.environ.get("DATABASE_URL", DEFAULT_URL)


def connect(**kwargs):
    return psycopg.connect(database_url(), connect_timeout=10, **kwargs)


def init_schema():
    """Create anything missing. Safe to run at every start; never touches existing rows."""
    with connect() as conn:
        conn.execute("SELECT pg_advisory_xact_lock(%s)", (SCHEMA_LOCK,))
        conn.execute(SCHEMA_SQL.read_text())


def reset():
    """Drop everything, raw events included. Pair it with generate_events.py --reset."""
    with connect() as conn:
        conn.execute("""
            DROP VIEW IF EXISTS pending_refunds, counted_refunds;
            DROP TABLE IF EXISTS derive_runs, brand_daily, customer_summary, events,
                                 delivery_outcomes, raw_deliveries;
            DROP FUNCTION IF EXISTS forbid_raw_change();
        """)
    init_schema()
