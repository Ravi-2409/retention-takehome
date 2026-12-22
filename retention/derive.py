"""Rebuild every derived table from raw_deliveries, in one transaction.

It is a full rebuild on purpose. A late refund or order can change any past day, so an
incremental job needs change tracking; a rebuild is idempotent by construction and takes
well under a second at this volume.
"""
from collections import Counter

from psycopg import IsolationLevel

from . import db
from .validate import parse

CUSTOMER_SUMMARY = """
INSERT INTO customer_summary
SELECT o.brand_id, o.customer_id, o.first_at, o.last_at, o.n, o.gross,
       coalesce(r.refunded, 0), o.gross - coalesce(r.refunded, 0)
FROM (SELECT brand_id, customer_id, min(occurred_at) AS first_at, max(occurred_at) AS last_at,
             count(*) AS n, sum(amount) AS gross
      FROM events WHERE type = 'order_placed' GROUP BY 1, 2) o
LEFT JOIN (SELECT brand_id, customer_id, sum(amount) AS refunded
           FROM counted_refunds GROUP BY 1, 2) r USING (brand_id, customer_id)
"""

# AT TIME ZONE 'UTC' keeps the day independent of the session's time zone.
BRAND_DAILY = """
INSERT INTO brand_daily
SELECT brand_id, day, sum(orders), sum(gross), sum(refunded), sum(gross) - sum(refunded)
FROM (SELECT brand_id, (occurred_at AT TIME ZONE 'UTC')::date AS day,
             1 AS orders, amount AS gross, 0 AS refunded
      FROM events WHERE type = 'order_placed'
      UNION ALL
      SELECT brand_id, (occurred_at AT TIME ZONE 'UTC')::date, 0, 0, amount
      FROM counted_refunds) x
GROUP BY brand_id, day
"""


def classify(raw_rows):
    """Give every delivery exactly one outcome. raw_rows must be in raw_id order."""
    outcomes, accepted = [], {}
    for raw_id, body in raw_rows:
        event, reason = parse(body)
        if event is None:
            outcomes.append((raw_id, "malformed", None, reason))
        elif event.event_id not in accepted:
            accepted[event.event_id] = (raw_id, event)
            outcomes.append((raw_id, "accepted", event.event_id, None))
        else:
            same = accepted[event.event_id][1] == event
            outcomes.append((raw_id, "duplicate" if same else "conflicting_duplicate",
                             event.event_id, None))
    return outcomes, list(accepted.values())


def run():
    """Returns a dict of counts describing what was built."""
    db.init_schema()
    with db.connect(autocommit=True) as conn:
        # Taken before the transaction starts: a second derive must not pick its snapshot
        # until the first one has committed. Released when the connection closes.
        conn.execute("SELECT pg_advisory_lock(%s)", (db.DERIVE_LOCK,))
        conn.isolation_level = IsolationLevel.REPEATABLE_READ  # one snapshot while webhooks keep landing
        with conn.transaction():
            raw = conn.execute("SELECT raw_id, body FROM raw_deliveries ORDER BY raw_id").fetchall()
            outcomes, accepted = classify(raw)

            # DELETE, not TRUNCATE: readers keep seeing the previous build until commit.
            for table in ("delivery_outcomes", "events", "customer_summary", "brand_daily"):
                conn.execute(f"DELETE FROM {table}")
            with conn.cursor().copy("COPY delivery_outcomes FROM STDIN") as copy:
                for row in outcomes:
                    copy.write_row(row)
            with conn.cursor().copy("COPY events (raw_id, event_id, brand_id, customer_id, type,"
                                    " occurred_at, order_id, amount) FROM STDIN") as copy:
                for raw_id, event in accepted:
                    copy.write_row((raw_id, *event))
            conn.execute(CUSTOMER_SUMMARY)
            conn.execute(BRAND_DAILY)
            conn.execute("INSERT INTO derive_runs (raw_deliveries) VALUES (%s)", (len(raw),))

            def count(table):
                return conn.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
            return {"raw_deliveries": len(raw),
                    "outcomes": dict(Counter(o[1] for o in outcomes)),
                    "malformed_reasons": dict(Counter(o[3] for o in outcomes if o[3])),
                    "pending_refunds": count("pending_refunds"),
                    "customer_summary_rows": count("customer_summary"),
                    "brand_daily_rows": count("brand_daily")}
