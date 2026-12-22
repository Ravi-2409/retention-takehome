"""Tests for generate_events.py: stream composition, determinism, and --post delivery behaviour.

Run:  python3 -m pytest test_generate_events.py -q

Delivery tests use a real in-process HTTP server (stdlib) rather than a socket mock:
mocks serialise requests, so they cannot observe concurrency - the one property that
most needs proving. Expected burst sizes and pauses are reconstructed by replaying the
seeded RNG from a copied state, so the schedule is checked exactly, not statistically.
"""
import json
import random
import socket
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

import generate_events as g

HERE = Path(__file__).parent


def run_cli(cwd, *args, timeout=180):
    """Run the generator as a subprocess in an isolated cwd (the cursor state file lives there)."""
    return subprocess.run([sys.executable, str(HERE / "generate_events.py"), *args],
                          cwd=cwd, capture_output=True, text=True, timeout=timeout)


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def _json_ok(body):
    try:
        json.loads(body)
        return 200
    except ValueError:
        return 400


class Sink:
    """Real HTTP endpoint: records every request and the peak number in flight."""

    def __init__(self, hold=0.0, status_for=None):
        self.hold, self.status_for = hold, status_for or (lambda body: 200)
        self.lock, self.received, self.inflight, self.peak = threading.Lock(), [], 0, 0
        sink = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_POST(self):
                with sink.lock:
                    sink.inflight += 1
                    sink.peak = max(sink.peak, sink.inflight)
                body = self.rfile.read(int(self.headers.get("Content-Length", 0))).decode()
                time.sleep(sink.hold)  # keep the request open so bursts overlap
                with sink.lock:
                    sink.received.append((body, self.headers.get("Content-Type")))
                    sink.inflight -= 1
                self.send_response(sink.status_for(body))
                self.end_headers()

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = "http://127.0.0.1:%d/webhook" % self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def bodies(self):
        return [b for b, _ in self.received]

    def close(self):
        self.server.shutdown()
        self.server.server_close()


@pytest.fixture
def make_sink():
    made = []

    def _make(**kw):
        s = Sink(**kw)
        made.append(s)
        return s

    yield _make
    for s in made:
        s.close()


def stream(seed=42):
    rng = random.Random(seed)
    events = g.build_valid_events(rng)
    deliveries, stats = g.build_deliveries(events, rng)
    return events, deliveries, stats, rng


def expected_schedule(rng, n, max_conc, max_delay):
    """Replay post_stream's RNG draws without consuming the real rng: burst sizes + pauses."""
    r = random.Random()
    r.setstate(rng.getstate())
    bursts, pauses, i = [], [], 0
    while i < n:
        k = r.randint(1, max_conc)
        bursts.append(min(k, n - i))
        i += k
        if max_delay > 0 and i < n:
            pauses.append(r.uniform(0, max_delay))
    return bursts, pauses


# ---------------------------------------------------------------- stream / truth

def test_same_seed_is_identical_and_different_seed_differs():
    _, d1, s1, _ = stream(42)
    _, d2, s2, _ = stream(42)
    _, d3, _, _ = stream(7)
    assert d1 == d2 and s1 == s2
    assert d1 != d3


def test_stream_composition_matches_stats():
    events, deliveries, stats, _ = stream()
    assert stats["total_deliveries"] == len(deliveries) == (
        stats["valid_events"] + stats["duplicate_deliveries"]
        + stats["conflicting_duplicate_deliveries"] + stats["orphan_refund_deliveries"]
        + stats["malformed_deliveries"])

    parsed, unparseable = [], 0
    for body in deliveries:
        try:
            parsed.append(json.loads(body))
        except ValueError:
            unparseable += 1
    assert unparseable == 2

    # every valid event is delivered, and its FIRST delivery carries the true payload
    by_id = {e["event_id"]: e for e in events}
    first_seen = {}
    for e in parsed:
        first_seen.setdefault(e.get("event_id"), e)
    assert set(by_id) <= set(first_seen)
    assert all(first_seen[i] == by_id[i] for i in by_id)

    # exactly 3 event_ids arrive with conflicting payloads (the buried test)
    variants = {}
    for e in parsed:
        variants.setdefault(e.get("event_id"), set()).add(json.dumps(e, sort_keys=True))
    assert sum(1 for v in variants.values() if len(v) > 1) == 3

    # exactly one refund references an order no valid event ever placed
    placed = {e["payload"]["order_id"] for e in events if e["type"] == "order_placed"}
    orphans = [e for e in parsed if e.get("type") == "order_refunded"
               and e.get("payload", {}).get("order_id") not in placed]
    assert len(orphans) == 1


def test_some_refunds_are_delivered_before_their_order():
    _, deliveries, _, _ = stream()
    first_pos = {}
    for i, body in enumerate(deliveries):
        try:
            e = json.loads(body)
        except ValueError:
            continue
        first_pos.setdefault((e.get("type"), e.get("payload", {}).get("order_id")), i)
    early = [oid for (t, oid), i in first_pos.items()
             if t == "order_refunded" and ("order_placed", oid) in first_pos
             and i < first_pos[("order_placed", oid)]]
    assert early


def test_truth_from_deliveries_matches_the_events_oracle():
    events, deliveries, build_stats, _ = stream()
    truth, stats = g.truth_from_deliveries(deliveries)
    assert truth == g.truth_from_events(events)  # first-wins + orphan rules reproduce the clean data
    assert all(b["net_revenue"] == b["gross_revenue"] - b["refund_amount"] for b in truth.values())
    assert stats["deliveries"] == len(deliveries)
    assert stats["valid_unique_events"] == build_stats["valid_events"] + 1  # + the well-formed orphan
    assert stats["duplicate_deliveries"] == build_stats["duplicate_deliveries"]
    assert stats["conflicting_duplicate_deliveries"] == 3
    assert stats["malformed_deliveries"] == 24
    assert stats["unmatched_refunds_so_far"] == 1  # only the orphan is left once the stream ends


def test_refunds_are_pending_mid_stream_and_resolve_by_the_end():
    _, deliveries, _, _ = stream()
    _, mid = g.truth_from_deliveries(deliveries[: len(deliveries) // 2])
    _, end = g.truth_from_deliveries(deliveries)
    assert mid["unmatched_refunds_so_far"] > end["unmatched_refunds_so_far"] == 1


# ---------------------------------------------------------------- --post behaviour

def test_sequential_post_delivers_everything_in_exact_order(make_sink):
    sink = make_sink()
    _, deliveries, _, rng = stream()
    g.post_stream(sink.url, deliveries, rng, 1, 0.0)
    assert sink.bodies() == deliveries          # nothing lost, nothing extra, same order
    assert sink.peak == 1                       # never more than one in flight
    assert {ct for _, ct in sink.received} == {"application/json"}


@pytest.mark.parametrize("max_conc", [2, 4])
def test_bursts_follow_the_seeded_schedule(make_sink, max_conc):
    sink = make_sink(hold=0.02)
    _, deliveries, _, rng = stream()
    deliveries = deliveries[:120]
    bursts, _ = expected_schedule(rng, len(deliveries), max_conc, 0.0)

    g.post_stream(sink.url, deliveries, rng, max_conc, 0.0)

    got = sink.bodies()
    assert sorted(got) == sorted(deliveries)
    i = 0
    for k in bursts:  # a burst is a barrier: its k requests all land before the next burst starts
        assert sorted(got[i:i + k]) == sorted(deliveries[i:i + k])
        i += k
    assert len(set(bursts)) > 1                 # concurrency really varies 1..N
    assert sink.peak == max(bursts) <= max_conc  # and the server saw exactly the biggest burst


def test_delay_pauses_between_bursts_as_scheduled(make_sink):
    sink = make_sink()
    _, deliveries, _, rng = stream()
    deliveries = deliveries[:30]
    bursts, pauses = expected_schedule(rng, len(deliveries), 3, 0.05)
    assert len(pauses) == len(bursts) - 1       # a pause after every burst except the last

    t0 = time.monotonic()
    g.post_stream(sink.url, deliveries, rng, 3, 0.05)
    elapsed = time.monotonic() - t0

    assert sum(pauses) <= elapsed <= sum(pauses) + 1.0
    assert sorted(sink.bodies()) == sorted(deliveries)


def test_summary_reports_status_codes_and_survives_a_dead_endpoint(make_sink, capsys):
    sink = make_sink(status_for=_json_ok)
    _, deliveries, _, rng = stream()
    g.post_stream(sink.url, deliveries, rng, 1, 0.0)
    err = capsys.readouterr().err
    assert "200: %d" % (len(deliveries) - 2) in err and "400: 2" in err

    g.post_stream("http://127.0.0.1:%d/webhook" % free_port(), deliveries[:3], rng, 1, 0.0)
    assert "error" in capsys.readouterr().err  # reported, not raised


def test_cli_clamps_concurrency_and_delay(make_sink, tmp_path):
    sink = make_sink(hold=0.002)
    result = run_cli(tmp_path, "--post", sink.url, "--concurrency", "99", "--delay", "-5", "--seed", "7")
    assert result.returncode == 0, result.stderr
    assert "max concurrency 4, max delay 0.0s" in result.stderr
    helptext = run_cli(tmp_path, "--help").stdout
    assert "default 1" in helptext and "default 42" in helptext  # documented defaults stay in sync
    assert sink.peak <= 4
    _, deliveries, _, _ = stream(7)
    assert sorted(sink.bodies()) == sorted(deliveries)
    assert "sent %d of %d" % (len(deliveries), len(deliveries)) in run_cli(tmp_path, "--status").stderr


# ---------------------------------------------------------------- cursor / batches

def test_next_delivers_consecutive_slices_and_truth_follows_the_cursor(make_sink, tmp_path):
    sink = make_sink()
    _, deliveries, _, _ = stream()
    n = len(deliveries)

    r = run_cli(tmp_path, "--post", sink.url, "--next", "500", "--delay", "0")
    assert r.returncode == 0, r.stderr
    assert "sent deliveries 1-500 of %d" % n in r.stderr
    assert sink.bodies() == deliveries[:500]
    truth = json.loads(run_cli(tmp_path, "--truth").stdout)
    assert truth["through_delivery"] == 500
    assert truth["brands"] == g.truth_from_deliveries(deliveries[:500])[0]  # truth = exactly what was sent
    assert "sent 500 of %d" % n in run_cli(tmp_path, "--status").stderr

    r = run_cli(tmp_path, "--post", sink.url, "--next", "all", "--delay", "0")
    assert r.returncode == 0, r.stderr
    assert sink.bodies() == deliveries  # slices concatenate to the full stream, in order
    truth = json.loads(run_cli(tmp_path, "--truth").stdout)
    assert truth["through_delivery"] == n
    assert truth["brands"] == g.truth_from_deliveries(deliveries)[0]

    r = run_cli(tmp_path, "--post", sink.url, "--next", "10", "--delay", "0")
    assert "already sent" in r.stderr and len(sink.bodies()) == n  # nothing re-sent past the end
    assert json.loads(run_cli(tmp_path, "--truth", "--upto", "300").stdout)["through_delivery"] == 300


def test_progress_ticks_only_when_asked(make_sink, tmp_path):
    sink = make_sink()
    _, deliveries, _, _ = stream()
    n = len(deliveries)
    quiet = run_cli(tmp_path, "--post", sink.url, "--next", "250", "--delay", "0")
    assert quiet.returncode == 0 and "..." not in quiet.stderr
    loud = run_cli(tmp_path, "--post", sink.url, "--next", "250", "--delay", "0", "--progress")
    assert loud.returncode == 0, loud.stderr
    ticks = [l.strip() for l in loud.stderr.splitlines() if l.startswith("  ...")]
    assert ticks == ["... 300/%d sent, %d remaining" % (n, n - 300),
                     "... 400/%d sent, %d remaining" % (n, n - 400)]  # absolute position, 500 is the summary line
    assert "sent deliveries 251-500 of %d" % n in loud.stderr


def test_dead_endpoint_leaves_the_cursor_where_it_was(make_sink, tmp_path):
    sink = make_sink()
    assert run_cli(tmp_path, "--post", sink.url, "--next", "5", "--delay", "0").returncode == 0
    r = run_cli(tmp_path, "--post", "http://127.0.0.1:%d/webhook" % free_port(), "--next", "5", "--delay", "0")
    assert r.returncode == 1 and "NOT advanced" in r.stderr
    assert "sent 5 of" in run_cli(tmp_path, "--status").stderr
    # rerunning the same --next resumes from 5, not 10
    assert run_cli(tmp_path, "--post", sink.url, "--next", "5", "--delay", "0").returncode == 0
    _, deliveries, _, _ = stream()
    assert sink.bodies() == deliveries[:10]


def test_seed_mismatch_is_refused_until_reset(make_sink, tmp_path):
    sink = make_sink()
    assert run_cli(tmp_path, "--post", sink.url, "--next", "5", "--delay", "0").returncode == 0
    r = run_cli(tmp_path, "--post", sink.url, "--next", "5", "--seed", "7", "--delay", "0")
    assert r.returncode != 0 and "--reset" in r.stderr
    assert len(sink.bodies()) == 5  # nothing was sent under the wrong seed
    assert run_cli(tmp_path, "--reset", "--post", sink.url, "--next", "5", "--seed", "7", "--delay", "0").returncode == 0
    _, d7, _, _ = stream(7)
    assert sink.bodies()[5:] == d7[:5]


def test_out_never_moves_the_cursor(tmp_path):
    _, deliveries, _, _ = stream()
    assert run_cli(tmp_path, "--out", "all.ndjson").returncode == 0
    assert (tmp_path / "all.ndjson").read_text().splitlines() == deliveries
    assert run_cli(tmp_path, "--out", "peek.ndjson", "--next", "10").returncode == 0
    assert (tmp_path / "peek.ndjson").read_text().splitlines() == deliveries[:10]
    assert "nothing sent" in run_cli(tmp_path, "--status").stderr
