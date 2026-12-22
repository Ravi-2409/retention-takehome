"""Prove the numbers: raw events vs the generator's --truth, and derived tables vs raw events.

The expected values are recomputed here from the raw bodies in plain Python. Nothing is
shared with derive's SQL, so a mistake in either one shows up as a difference. The only
shared code is validate.parse, and the --truth checks cover that.
"""
import json
import subprocess
import sys
from collections import Counter, defaultdict
from pathlib import Path

from psycopg import IsolationLevel

from . import db
from .validate import parse

ROOT = Path(__file__).resolve().parent.parent
GENERATOR = ROOT / "generate_events.py"
MAX_DIFFS = 10
BRAND_METRICS = ("orders", "gross_revenue", "refunds", "refund_amount", "net_revenue", "unique_customers")


class TruthUnavailable(Exception):
    pass


def load_truth(truth_file=None, state_dir=".", seed=None):
    """Read a saved --truth file, or ask the generator (its cursor file lives in state_dir)."""
    if truth_file:
        try:
            return json.loads(Path(truth_file).read_text())
        except (OSError, ValueError) as err:
            raise TruthUnavailable(f"cannot read {truth_file}: {err}")
    state = Path(state_dir) / ".generate_events.state"
    if seed is None:  # use the seed that was actually sent
        seed = json.loads(state.read_text())["seed"] if state.exists() else 42
    proc = subprocess.run([sys.executable, str(GENERATOR), "--truth", "--seed", str(seed)],
                          cwd=state_dir, capture_output=True, text=True)
    if proc.returncode:
        raise TruthUnavailable(proc.stderr.strip())
    return json.loads(proc.stdout)


def recompute(raw_rows):
    """Everything we expect to find, computed from raw (raw_id, body) rows in arrival order."""
    first, outcomes, malformed_bodies = {}, {}, set()
    for raw_id, body in raw_rows:
        event, _ = parse(body)
        if event is None:
            outcomes[raw_id] = "malformed"
            malformed_bodies.add(body)
        elif event.event_id not in first:
            outcomes[raw_id] = "accepted"
            first[event.event_id] = event
        else:
            outcomes[raw_id] = "duplicate" if first[event.event_id] == event else "conflicting_duplicate"

    owner = {}  # (brand, order_id) -> customer who placed it
    for e in first.values():
        if e.type == "order_placed":
            owner.setdefault((e.brand_id, e.order_id), e.customer_id)

    brands = defaultdict(Counter)
    customers = defaultdict(lambda: {"times": [], "gross": 0, "refund": 0})
    daily = defaultdict(Counter)
    pending = set()
    for e in first.values():
        day = (e.brand_id, e.occurred_at.date())
        if e.type == "order_placed":
            c = customers[(e.brand_id, e.customer_id)]
            c["times"].append(e.occurred_at)
            c["gross"] += e.amount
            daily[day].update(orders=1, gross=e.amount)
            brands[e.brand_id].update(orders=1, gross_revenue=e.amount)
        elif (e.brand_id, e.order_id) in owner:
            customers[(e.brand_id, owner[(e.brand_id, e.order_id)])]["refund"] += e.amount
            daily[day].update(refund=e.amount)
            brands[e.brand_id].update(refunds=1, refund_amount=e.amount)
        else:
            pending.add(e.event_id)
    for brand, _ in customers:
        brands[brand]["unique_customers"] += 1
    for b in brands.values():
        b["net_revenue"] = b["gross_revenue"] - b["refund_amount"]

    return {
        "outcomes": outcomes, "events": first, "pending": pending,
        "distinct_malformed": len(malformed_bodies),
        "brands": {(b, m): v[m] for b, v in brands.items() for m in BRAND_METRICS},
        "customer_summary": {k: (min(c["times"]), max(c["times"]), len(c["times"]),
                                 c["gross"], c["refund"], c["gross"] - c["refund"])
                             for k, c in customers.items()},
        "brand_daily": {k: (d["orders"], d["gross"], d["refund"], d["gross"] - d["refund"])
                        for k, d in daily.items()},
    }


def _show(value):
    if isinstance(value, tuple):
        return "(" + ", ".join(_show(v) for v in value) + ")"
    return "missing" if value is None else str(value)


def diff(expected, actual):
    """Readable differences between two dicts, in key order."""
    return [f"{_show(key)}: expected {_show(expected.get(key))}, got {_show(actual.get(key))}"
            for key in sorted(expected.keys() | actual.keys())
            if expected.get(key) != actual.get(key)]


def truth_checks(truth, want):
    """raw vs --truth. Yields (check name, list of differences)."""
    stats = truth["stream_stats"]
    seen = Counter(want["outcomes"].values())
    received, extra = len(want["outcomes"]), len(want["outcomes"]) - stats["deliveries"]

    if extra <= 0:
        yield "every delivery sent is in raw", diff({"deliveries": stats["deliveries"]}, {"deliveries": received})
        yield "duplicate / conflicting / malformed counts match", diff(
            {k: stats[k + "_deliveries"] for k in ("duplicate", "conflicting_duplicate", "malformed")},
            {k: seen[k] for k in ("duplicate", "conflicting_duplicate", "malformed")})
    else:
        # A slice that was re-sent after a failure leaves more raw rows than --truth knows about.
        # That is legitimate, so per-kind counts become lower bounds. The distinct counts below stay exact.
        yield f"every delivery sent is in raw ({extra} more than sent once: re-delivered or hand-made)", []
        yield "duplicate / conflicting / malformed counts are at least the truth", [
            f"{k}: expected at least {stats[k + '_deliveries']}, got {seen[k]}"
            for k in ("duplicate", "conflicting_duplicate", "malformed") if seen[k] < stats[k + "_deliveries"]]
    yield "distinct malformed bodies match", diff(
        {"malformed": stats["malformed_deliveries"]}, {"malformed": want["distinct_malformed"]})
    yield "unique valid events match", diff(
        {"events": stats["valid_unique_events"]}, {"events": len(want["events"])})
    yield "refunds still waiting for their order match", diff(
        {"pending": stats["unmatched_refunds_so_far"]}, {"pending": len(want["pending"])})

    expected = {(b, m): row[m] for b, row in truth["brands"].items() for m in BRAND_METRICS}
    # a brand with no events yet is all zeros in --truth and absent from raw
    yield "per-brand totals match", diff({k: v for k, v in expected.items() if v},
                                         {k: v for k, v in want["brands"].items() if v})


def derived_checks(conn, want):
    """derived tables vs raw. Yields (check name, list of differences)."""
    last = conn.execute("SELECT raw_deliveries FROM derive_runs ORDER BY run_id DESC LIMIT 1").fetchone()
    n_raw, n_seen = len(want["outcomes"]), last[0] if last else None
    yield "derive has seen every raw delivery", [] if n_seen == n_raw else [
        f"raw has {n_raw} deliveries, the last derive saw {n_seen or 'none'}: run derive again"]

    yield "every delivery has the right outcome", diff(
        want["outcomes"], dict(conn.execute("SELECT raw_id, outcome FROM delivery_outcomes").fetchall()))
    rows = conn.execute("SELECT event_id, brand_id, customer_id, type, occurred_at, order_id, amount FROM events")
    yield "events table equals raw, deduplicated", diff(
        {k: tuple(e) for k, e in want["events"].items()}, {r[0]: r for r in rows})
    yield "pending refunds match", diff(
        dict.fromkeys(want["pending"], "pending"),
        {r[0]: "pending" for r in conn.execute("SELECT event_id FROM pending_refunds")})

    rows = conn.execute("SELECT brand_id, customer_id, first_order_at, last_order_at, order_count,"
                        " gross_revenue, refund_amount, net_revenue FROM customer_summary").fetchall()
    yield (f"customer_summary: {len(rows)} rows, every column",
           diff(want["customer_summary"], {r[:2]: r[2:] for r in rows}))
    rows = conn.execute("SELECT brand_id, day, orders, gross_revenue, refund_amount, net_revenue"
                        " FROM brand_daily").fetchall()
    yield (f"brand_daily: {len(rows)} rows, every column",
           diff(want["brand_daily"], {r[:2]: r[2:] for r in rows}))


def end_to_end_checks(conn, truth):
    """derived tables vs --truth directly, without going through our own recompute."""
    metrics = ("orders", "gross_revenue", "refund_amount", "net_revenue")
    expected = {(b, m): row[m] for b, row in truth["brands"].items() for m in metrics if row[m]}
    for table, orders in (("customer_summary", "order_count"), ("brand_daily", "orders")):
        got = {(r[0], m): int(v) for r in conn.execute(
            f"SELECT brand_id, sum({orders}), sum(gross_revenue), sum(refund_amount), sum(net_revenue)"
            f" FROM {table} GROUP BY brand_id") for m, v in zip(metrics, r[1:]) if v}
        yield f"{table} summed per brand equals --truth", diff(expected, got)


def run(truth_file=None, state_dir=".", seed=None, out=print):
    """Print a report. Returns True only if every check passed."""
    db.init_schema()
    failures = total = 0

    def section(title, checks):
        nonlocal failures, total
        out(f"\n{title}")
        for name, problems in checks:
            total += 1
            failures += bool(problems)
            out(f"  {'FAIL' if problems else 'PASS'}  {name}")
            for line in problems[:MAX_DIFFS]:
                out(f"          {line}")
            if len(problems) > MAX_DIFFS:
                out(f"          ... and {len(problems) - MAX_DIFFS} more")

    try:
        truth = load_truth(truth_file, state_dir, seed)
    except TruthUnavailable as err:
        out(f"FAIL  could not get --truth: {err}")
        return False
    out(f"truth: seed {truth['seed']}, deliveries 1-{truth['through_delivery']} of {truth['of']}")

    with db.connect() as conn:
        conn.isolation_level = IsolationLevel.REPEATABLE_READ
        want = recompute(conn.execute("SELECT raw_id, body FROM raw_deliveries ORDER BY raw_id").fetchall())
        section("raw events vs generator --truth", truth_checks(truth, want))
        section("derived tables vs raw events", derived_checks(conn, want))
        section("derived tables vs generator --truth", end_to_end_checks(conn, truth))

    out(f"\n{'FAIL' if failures else 'PASS'}: {total - failures} of {total} checks passed")
    return not failures
