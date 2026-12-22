"""q1-q3 on a data set small enough to work out by hand."""
from pathlib import Path

import pytest

from retention import derive
from tests.conftest import event, land, query, refund

SQL = Path(__file__).resolve().parent.parent / "sql"


@pytest.fixture(autouse=True)
def orders():
    rows = [  # (customer, order times)
        ("a", ["2026-04-01T00:00:00Z", "2026-05-01T00:00:00Z", "2026-06-20T00:00:00Z"]),  # 30 days exactly: in
        ("b", ["2026-04-01T00:00:00Z", "2026-05-01T00:00:01Z"]),                          # one second over: out
        ("c", ["2026-04-05T00:00:00Z", "2026-04-15T00:00:00Z"]),                          # 10 days
        ("d", ["2026-04-20T00:00:00Z"]),                                                  # never came back
        ("e", ["2026-06-10T00:00:00Z"]),                                                  # too recent to judge
    ]
    n = 0
    for customer, times in rows:
        for at in times:
            n += 1
            land(event(f"e{n}", f"o{n}", at=at, customer=customer))
    land(refund("r1", "o1", at="2026-07-09T00:00:00Z", customer="a"))  # refunds are not activity
    land(event("x1", "ox", at="2026-06-20T00:00:00Z", customer="a", brand="brand_02"))  # same id, other brand
    derive.run()


def run(name):
    return query((SQL / name).read_text())


def test_q1_cohort_triangle():
    assert [(r[0], r[1], r[2], r[3]) for r in run("q1.sql")] == [
        ("2026-04", 4, 0, 4), ("2026-04", 4, 1, 2), ("2026-04", 4, 2, 1),
        ("2026-06", 2, 0, 2)]


def test_q2_repeat_within_30_days():
    # a and c repeat in time. All 6 customers; the 4 April ones have had their full 30 days.
    assert [tuple(map(float, r)) for r in run("q2.sql")] == [(6, 2, 33.3, 4, 2, 50.0)]


def test_q3_days_to_second_order():
    # gaps for brand_01: 10, 30, 30.00001 -> median 30, p90 30, mean 23.3
    brand_01, brand_02 = run("q3.sql")
    assert (brand_01[0], *map(float, brand_01[1:])) == ("brand_01", 5, 3, 30, 30, 23.3, 33)
    assert brand_02 == ("brand_02", 1, 0, None, None, None, None)  # nobody repeated: no number, not 0
