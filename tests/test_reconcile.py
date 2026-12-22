"""A reconcile that always says PASS is worse than none, so break things and see it notice."""
import json
import random

import pytest

import generate_events as g
from retention import db, derive, reconcile
from tests.conftest import event, land

RNG = random.Random(99)
STREAM = g.build_deliveries(g.build_valid_events(RNG), RNG)[0]


@pytest.fixture
def check(tmp_path):
    """Run reconcile against the truth for STREAM; returns (passed, report)."""
    brands, stats = g.truth_from_deliveries(STREAM)
    truth = tmp_path / "truth.json"
    truth.write_text(json.dumps({"seed": 99, "through_delivery": len(STREAM), "of": len(STREAM),
                                 "brands": brands, "stream_stats": stats}))

    def _check():
        lines = []
        return reconcile.run(truth_file=truth, out=lines.append), "\n".join(lines)
    return _check


# (how to break it, whether derive runs again afterwards, check that has to fail)
CORRUPTIONS = {
    "one rupee off in one day": (
        "UPDATE brand_daily SET net_revenue = net_revenue + 1 WHERE (brand_id, day) ="
        " (SELECT brand_id, day FROM brand_daily ORDER BY 1, 2 LIMIT 1)", False, "brand_daily: "),
    "two days swapped, totals unchanged": (
        "UPDATE brand_daily SET orders = orders + CASE day WHEN '2026-05-01' THEN 1 ELSE -1 END"
        " WHERE brand_id = 'brand_01' AND day IN ('2026-05-01', '2026-05-02')", False, "brand_daily: "),
    "a customer is missing": (
        "DELETE FROM customer_summary WHERE customer_id = (SELECT min(customer_id) FROM customer_summary)",
        False, "customer_summary: "),
    "a wrong date, all money correct": (
        "UPDATE customer_summary SET last_order_at = last_order_at + interval '1 second'"
        " WHERE customer_id = (SELECT min(customer_id) FROM customer_summary)", False, "customer_summary: "),
    "a malformed delivery is unreported": (
        "DELETE FROM delivery_outcomes WHERE raw_id ="
        " (SELECT min(raw_id) FROM delivery_outcomes WHERE outcome = 'malformed')", False, "right outcome"),
    # raw and derived agree with each other here; only the generator's truth can tell
    "a valid event was lost before derive": (
        "ALTER TABLE raw_deliveries DISABLE TRIGGER raw_append_only;"
        "DELETE FROM raw_deliveries WHERE raw_id = (SELECT min(raw_id) FROM events)",
        True, "every delivery sent is in raw"),
}


@pytest.mark.parametrize("name", CORRUPTIONS)
def test_reconcile_catches(check, name):
    sql, rederive, failing_check = CORRUPTIONS[name]
    land(*STREAM)
    derive.run()
    passed, report = check()
    assert passed, report

    with db.connect() as conn:
        conn.execute(sql)
    if rederive:
        derive.run()
    passed, report = check()
    assert not passed
    assert any(line.startswith("  FAIL") and failing_check in line for line in report.splitlines()), report
    assert "expected" in report  # and it says what differs


def test_stale_tables_fail_but_a_resent_slice_does_not(check):
    land(*STREAM)
    derive.run()
    land(*STREAM[:50])  # a slice re-sent after a transport failure
    passed, report = check()
    assert not passed and "run derive again" in report
    derive.run()
    passed, report = check()
    assert passed, report

    land(event("hand-made"))  # extra data the generator never sent is a real difference
    derive.run()
    assert not check()[0]
