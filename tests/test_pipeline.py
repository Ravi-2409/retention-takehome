"""What must hold for ingest and derive. README explains why these tests and not others."""
import json
import subprocess
import sys
from datetime import date
from pathlib import Path

import psycopg
import pytest

from retention import db, derive, reconcile
from tests.conftest import event, land, post, query, refund

GENERATOR = Path(__file__).resolve().parent.parent / "generate_events.py"


def derived_tables():
    return (query("SELECT * FROM customer_summary ORDER BY brand_id, customer_id"),
            query("SELECT * FROM brand_daily ORDER BY brand_id, day"))


def send(url, cwd, seed, *args):
    r = subprocess.run([sys.executable, str(GENERATOR), "--post", url, "--delay", "0", "--seed", str(seed), *args],
                       cwd=cwd, capture_output=True, text=True, timeout=180)
    assert r.returncode == 0, r.stderr


@pytest.mark.parametrize("seed", [42, 2026])
def test_slices_in_concurrent_bursts_equal_one_sequential_run(server, tmp_path, seed):
    """The assignment in one test: any delivery pattern, any derive schedule, same numbers."""
    one_shot, sliced = tmp_path / "one", tmp_path / "sliced"
    one_shot.mkdir(), sliced.mkdir()

    send(server, one_shot, seed)
    derive.run()
    assert reconcile.run(state_dir=one_shot)
    expected = derived_tables()

    db.reset()
    for size in ("400", "1", "700", "all"):
        send(server, sliced, seed, "--next", size, "--concurrency", "4")
        derive.run()
        assert reconcile.run(state_dir=sliced)  # right in the middle of the stream too, not only at the end
    assert derived_tables() == expected

    derive.run()
    assert derived_tables() == expected  # running it again changes nothing


GOOD = event("e-good")
BAD_BODIES = [
    (b"", "invalid_json"), (b"<xml/>", "invalid_json"), (b'{"event_id": "cut', "invalid_json"),
    (b"\xff\xfe\x00", "invalid_json"), (b"[" * 200_000, "invalid_json"),
    (b"null", "not_an_object"), (b"[1]", "not_an_object"),
    ({**GOOD, "event_id": None}, "bad_event_id"),
    ({**GOOD, "customer_id": "nul\x00byte"}, "bad_customer_id"),  # valid JSON that Postgres TEXT rejects
    ({**GOOD, "customer_id": "\ud800"}, "bad_customer_id"),       # same: a lone surrogate
    ({**GOOD, "type": ["order_placed"]}, "unknown_type"),
    ({**GOOD, "occurred_at": "2026-02-30T00:00:00Z"}, "bad_occurred_at"),
    ({**GOOD, "occurred_at": 1775000000}, "bad_occurred_at"),
    ({**GOOD, "payload": "o1"}, "bad_payload"),
    ({**GOOD, "payload": {**GOOD["payload"], "amount": True}}, "bad_amount"),
    ({**GOOD, "payload": {**GOOD["payload"], "amount": 499.0}}, "bad_amount"),
    ({**GOOD, "payload": {**GOOD["payload"], "amount": 10**30}}, "amount_out_of_range"),
    ({**GOOD, "payload": {**GOOD["payload"], "currency": "USD"}}, "bad_currency"),
]


def test_hostile_bodies_are_recorded_byte_for_byte_with_a_reason(server):
    sent = [b if isinstance(b, bytes) else json.dumps(b).encode() for b, _ in BAD_BODIES]
    for body, (_, reason) in zip(sent, BAD_BODIES):
        status, answer = post(server, body)
        assert (status, answer["reason"]) == (200, reason)
    assert post(server, json.dumps(GOOD).encode())[1]["valid"]  # endpoint is still healthy

    assert [r[0] for r in query("SELECT body FROM raw_deliveries ORDER BY raw_id")][:-1] == sent
    derive.run()  # one poisoned row must not take the batch job down either
    reasons = query("SELECT reason FROM delivery_outcomes WHERE outcome = 'malformed' ORDER BY raw_id")
    assert [r[0] for r in reasons] == [reason for _, reason in BAD_BODIES]
    # the bad deliveries that reused e-good's id did not use up its "first delivery wins" slot
    assert query("SELECT event_id, amount FROM events") == [("e-good", 500)]


def test_first_valid_delivery_wins_and_later_ones_are_labelled():
    reordered = json.dumps(dict(reversed(event("e1").items())), indent=1)  # same event, different bytes
    land(event("e1"), event("e1", amount=1000), reordered, event("e1"))
    derive.run()
    assert query("SELECT outcome FROM delivery_outcomes ORDER BY raw_id") == [
        ("accepted",), ("conflicting_duplicate",), ("duplicate",), ("duplicate",)]
    assert query("SELECT orders, gross_revenue FROM brand_daily") == [(1, 500)]


def test_a_refund_waits_for_its_order_then_changes_days_already_summarised():
    land(event("p0", "o0", at="2026-04-12T09:00:00Z", amount=300),
         refund("r1", "o1", at="2026-04-12T10:00:00Z", amount=200),   # its order comes later
         refund("r9", "o1", at="2026-04-12T10:00:00Z", brand="brand_02"))  # another brand's "o1"
    derive.run()
    assert query("SELECT day, orders, gross_revenue, refund_amount, net_revenue FROM brand_daily") == [
        (date(2026, 4, 12), 1, 300, 0, 300)]
    assert query("SELECT event_id FROM pending_refunds ORDER BY 1") == [("r1",), ("r9",)]

    land(event("p1", "o1", at="2026-04-10T10:00:00Z", amount=500),
         event("p2", "o1", at="2026-04-10T11:00:00Z", amount=500))  # same order_id twice: must not double the refund
    derive.run()
    assert query("SELECT day, orders, gross_revenue, refund_amount, net_revenue FROM brand_daily ORDER BY day") == [
        (date(2026, 4, 10), 2, 1000, 0, 1000), (date(2026, 4, 12), 1, 300, 200, 100)]
    assert query("SELECT order_count, gross_revenue, refund_amount, net_revenue FROM customer_summary") == [
        (3, 1300, 200, 1100)]
    assert query("SELECT event_id FROM pending_refunds") == [("r9",)]


def test_days_are_utc_whatever_the_session_time_zone(monkeypatch):
    monkeypatch.setenv("PGTZ", "Asia/Kolkata")
    assert query("SHOW timezone") == [("Asia/Kolkata",)]
    land(event("e1", "o1", at="2026-04-30T23:59:59Z"), event("e2", "o2", at="2026-05-01T00:00:00Z"))
    derive.run()
    assert query("SELECT day FROM brand_daily ORDER BY day") == [(date(2026, 4, 30),), (date(2026, 5, 1),)]


def test_never_acknowledges_what_it_could_not_store(server):
    body = json.dumps(GOOD).encode()
    with db.connect(autocommit=True) as conn:
        conn.execute("ALTER TABLE raw_deliveries RENAME TO hidden")
        try:
            assert post(server, body)[0] == 503
        finally:
            conn.execute("ALTER TABLE hidden RENAME TO raw_deliveries")
        # and it recovers by itself when Postgres drops its connections
        conn.execute("SELECT pg_terminate_backend(pid) FROM pg_stat_activity"
                     " WHERE datname = current_database() AND pid <> pg_backend_pid()")
    assert post(server, body)[0] == 200
    assert query("SELECT count(*) FROM raw_deliveries") == [(1,)]


@pytest.mark.parametrize("sql", ["UPDATE raw_deliveries SET body = ''", "DELETE FROM raw_deliveries",
                                 "TRUNCATE raw_deliveries"])
def test_raw_is_append_only(sql):
    land(GOOD)
    with pytest.raises(psycopg.errors.RaiseException, match="append-only"), db.connect() as conn:
        conn.execute(sql)
