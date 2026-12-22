#!/usr/bin/env python3
"""Applied Retention take-home - webhook event generator.

Deterministic for a given --seed (default 42). Stdlib only.

Modes:
  python3 generate_events.py --post http://localhost:8000/webhook   POST the whole stream
  python3 generate_events.py --post URL --next 300                   POST only the next 300 deliveries
  python3 generate_events.py --post URL --next all                   POST whatever is left
  python3 generate_events.py --truth                                 ground truth for everything sent so far
  python3 generate_events.py --truth --upto N                        ground truth through the first N deliveries
  python3 generate_events.py --status / --reset                      where the stream is / start it over
  python3 generate_events.py --out events.ndjson [--next X]          write the stream (or the upcoming X) to a file;
                                                                     never moves the cursor
      --concurrency N   deliver in bursts of 1..N concurrent requests (N up to 4, default 1)
      --delay S         random pause of 0..S seconds between bursts (S up to 4, default 1;
                        use --delay 0 for a fast local run)
      --progress        print a tick every 100 deliveries (position in the stream, remaining)

Cursor: --post remembers how much of the stream it has sent in ./.generate_events.state,
so consecutive --next runs continue where the last one stopped. The cursor advances only
when every request got an HTTP response; after a transport failure just rerun the same
--next (re-delivery is safe - it is only more retries). Resetting your database? --reset too.

The delivery stream INTENTIONALLY contains:
  * duplicate deliveries (webhook retries - identical payloads re-sent later)
  * out-of-order events (including refunds delivered before their order)
  * malformed deliveries (missing fields, wrong types, invalid JSON, unknown event types)
  * refunds referencing orders that never appear in the stream

Ground truth counts a valid event exactly once: well-formed, deduplicated by event_id
(first delivery wins), refunds applied once their order has arrived - until then they are
pending, not errors. --truth is computed from exactly the deliveries sent so far.
"""
import argparse
import json
import os
import random
import sys
import uuid
from datetime import datetime, timedelta, timezone

BASE = datetime(2026, 4, 1, tzinfo=timezone.utc)
DAYS = 120
BRANDS = ["brand_%02d" % i for i in range(1, 6)]
PRICES = [199, 349, 499, 799, 999, 1499, 2499, 4999]
STATE_FILE = ".generate_events.state"
TYPES = ("order_placed", "order_refunded")


def iso(dt):
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def build_valid_events(rng):
    """All well-formed, unique-event_id order/refund events, chronological."""
    events = []
    order_n = 0
    for c in range(800):
        brand = rng.choice(BRANDS)
        cust = "c_%04d" % c
        t = BASE + timedelta(days=rng.uniform(0, DAYS - 1), seconds=rng.uniform(0, 86399))
        while t < BASE + timedelta(days=DAYS):
            order_n += 1
            oid = "o_%05d" % order_n
            amount = rng.choice(PRICES)
            events.append({
                "event_id": str(uuid.UUID(int=rng.getrandbits(128))),
                "brand_id": brand, "customer_id": cust,
                "type": "order_placed", "occurred_at": iso(t),
                "payload": {"order_id": oid, "amount": amount, "currency": "INR"},
            })
            if rng.random() < 0.07:  # some orders get refunded 1-10 days later
                rt = t + timedelta(days=rng.uniform(1, 10))
                r_amount = amount if rng.random() < 0.5 else amount // 2
                events.append({
                    "event_id": str(uuid.UUID(int=rng.getrandbits(128))),
                    "brand_id": brand, "customer_id": cust,
                    "type": "order_refunded", "occurred_at": iso(rt),
                    "payload": {"order_id": oid, "amount": r_amount, "currency": "INR"},
                })
            if rng.random() >= 0.55:  # ~55% of customers keep ordering
                break
            t += timedelta(days=max(1.0, rng.lognormvariate(2.5, 0.9)))
    events.sort(key=lambda e: e["occurred_at"])
    return events


def build_deliveries(events, rng):
    """Turn valid events into a corrupted, disordered delivery stream."""
    stats = {"valid_events": len(events), "duplicate_deliveries": 0,
             "conflicting_duplicate_deliveries": 3, "orphan_refund_deliveries": 1,
             "malformed_deliveries": 0}
    items = []  # (delivery_time, body_string)
    for e in events:
        t = datetime.strptime(e["occurred_at"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
        jitter = timedelta(days=rng.uniform(-1, 1))
        if e["type"] == "order_refunded" and rng.random() < 0.3:
            jitter -= timedelta(days=rng.uniform(3, 20))  # refund arrives before its order
        items.append((t + jitter, json.dumps(e)))

    # webhook retries: exact duplicate deliveries, re-sent up to 2 days later
    for key, body in rng.sample(items, int(len(items) * 0.06)):
        items.append((key + timedelta(days=rng.uniform(0.01, 2)), body))
        stats["duplicate_deliveries"] += 1

    # conflicting duplicates: same event_id, different amount, delivered later
    orders_only = [i for i in items if '"order_placed"' in i[1]]
    for key, body in rng.sample(orders_only, 3):
        e = json.loads(body)
        e["payload"]["amount"] += 500
        items.append((key + timedelta(days=2), json.dumps(e)))

    # one refund for an order that never existed
    orphan = {"event_id": str(uuid.UUID(int=rng.getrandbits(128))),
              "brand_id": rng.choice(BRANDS), "customer_id": "c_9999",
              "type": "order_refunded", "occurred_at": iso(BASE + timedelta(days=60)),
              "payload": {"order_id": "o_90000", "amount": 999, "currency": "INR"}}
    items.append((BASE + timedelta(days=60), json.dumps(orphan)))

    # malformed deliveries
    def m_ev(**kw):
        e = {"event_id": str(uuid.UUID(int=rng.getrandbits(128))),
             "brand_id": rng.choice(BRANDS),
             "customer_id": "c_%04d" % rng.randrange(800),
             "type": "order_placed",
             "occurred_at": iso(BASE + timedelta(days=rng.uniform(0, DAYS))),
             "payload": {"order_id": "o_%05d" % rng.randrange(80000, 90000),
                         "amount": rng.choice(PRICES), "currency": "INR"}}
        e.update(kw)
        return e

    malformed = []
    for _ in range(8):   # missing amount
        e = m_ev(); del e["payload"]["amount"]; malformed.append(json.dumps(e))
    for _ in range(6):   # amount as a formatted string
        e = m_ev(); e["payload"]["amount"] = "1,499"; malformed.append(json.dumps(e))
    for _ in range(5):   # unknown event type
        malformed.append(json.dumps(m_ev(type="customer_pinged")))
    for _ in range(3):   # garbage timestamp
        malformed.append(json.dumps(m_ev(occurred_at="yesterday")))
    malformed.append('{"event_id": "truncated json')
    malformed.append("<xml>this is not json</xml>")
    for body in malformed:
        items.append((BASE + timedelta(days=rng.uniform(0, DAYS)), body))
    stats["malformed_deliveries"] = len(malformed)

    items.sort(key=lambda kv: kv[0])
    stats["total_deliveries"] = len(items)
    return [body for _, body in items], stats


def truth_from_events(events):
    """Reference truth straight from the clean event list (used by the tests as an oracle)."""
    per = {b: {"orders": 0, "gross_revenue": 0, "refunds": 0,
               "refund_amount": 0, "customers": set()} for b in BRANDS}
    for e in events:
        b, p = e["brand_id"], e["payload"]
        if e["type"] == "order_placed":
            per[b]["orders"] += 1
            per[b]["gross_revenue"] += p["amount"]
            per[b]["customers"].add(e["customer_id"])
        else:
            per[b]["refunds"] += 1
            per[b]["refund_amount"] += p["amount"]
    return _finish(per)


def _finish(per):
    return {b: {"orders": d["orders"], "gross_revenue": d["gross_revenue"],
                "refunds": d["refunds"], "refund_amount": d["refund_amount"],
                "net_revenue": d["gross_revenue"] - d["refund_amount"],
                "unique_customers": len(d["customers"])}
            for b, d in per.items()}


def parse_valid(body):
    """The event dict if body is a well-formed order/refund event, else None."""
    try:
        e = json.loads(body)
        p = e["payload"]
        ok = (isinstance(e["event_id"], str) and isinstance(e["brand_id"], str)
              and isinstance(e["customer_id"], str) and e["type"] in TYPES
              and isinstance(p["order_id"], str)
              and isinstance(p["amount"], int) and not isinstance(p["amount"], bool)
              and p["amount"] >= 0)
        datetime.strptime(e["occurred_at"], "%Y-%m-%dT%H:%M:%SZ")
    except (ValueError, KeyError, TypeError):
        return None
    return e if ok else None


def truth_from_deliveries(bodies):
    """Ground truth + stream stats computed from exactly the deliveries sent so far."""
    stats = {"deliveries": len(bodies), "valid_unique_events": 0, "duplicate_deliveries": 0,
             "conflicting_duplicate_deliveries": 0, "malformed_deliveries": 0,
             "unmatched_refunds_so_far": 0}
    first = {}  # event_id -> (body, event): first delivery wins
    for body in bodies:
        e = parse_valid(body)
        if e is None:
            stats["malformed_deliveries"] += 1
        elif e["event_id"] not in first:
            first[e["event_id"]] = (body, e)
        elif first[e["event_id"]][0] == body:
            stats["duplicate_deliveries"] += 1
        else:
            stats["conflicting_duplicate_deliveries"] += 1
    events = [e for _, e in first.values()]
    stats["valid_unique_events"] = len(events)
    placed = {e["payload"]["order_id"] for e in events if e["type"] == "order_placed"}
    per = {b: {"orders": 0, "gross_revenue": 0, "refunds": 0,
               "refund_amount": 0, "customers": set()} for b in BRANDS}
    for e in events:
        b, p = e["brand_id"], e["payload"]
        if e["type"] == "order_placed":
            per[b]["orders"] += 1
            per[b]["gross_revenue"] += p["amount"]
            per[b]["customers"].add(e["customer_id"])
        elif p["order_id"] in placed:
            per[b]["refunds"] += 1
            per[b]["refund_amount"] += p["amount"]
        else:
            stats["unmatched_refunds_so_far"] += 1
    return _finish(per), stats


def post_stream(url, deliveries, rng, max_conc, max_delay, progress=None):
    """Deliver in bursts: each burst is 1..max_conc concurrent requests, then a random pause.
    Burst sizes and pauses come from the seeded rng; in-flight order within a burst does not.
    progress=(offset, total) prints a tick every 100 deliveries. Returns {status_or_error: count}."""
    import time
    import urllib.error
    import urllib.request
    from concurrent.futures import ThreadPoolExecutor

    def send(body):
        req = urllib.request.Request(url, data=body.encode(),
                                     headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                return resp.status
        except urllib.error.HTTPError as err:
            return err.code
        except (urllib.error.URLError, OSError) as err:
            return "error: %s" % err

    codes = {}
    i = 0
    with ThreadPoolExecutor(max_workers=max_conc) as pool:
        while i < len(deliveries):
            k = rng.randint(1, max_conc)
            for status in pool.map(send, deliveries[i:i + k]):
                codes[status] = codes.get(status, 0) + 1
            if progress and i + k < len(deliveries):  # absolute position; the final line is the summary
                before, done = progress[0] + i, progress[0] + i + k
                if done // 100 > before // 100:
                    print("  ... %d/%d sent, %d remaining" % (done, progress[1], progress[1] - done),
                          file=sys.stderr)
            i += k
            if max_delay > 0 and i < len(deliveries):
                time.sleep(rng.uniform(0, max_delay))
    print("delivered %d requests (max concurrency %d, max delay %.1fs), response codes: %s"
          % (len(deliveries), max_conc, max_delay, codes), file=sys.stderr)
    return codes


def load_state():
    try:
        with open(STATE_FILE) as f:
            return json.load(f)
    except FileNotFoundError:
        return None


def save_state(seed, cursor, total):
    with open(STATE_FILE, "w") as f:
        json.dump({"seed": seed, "cursor": cursor, "total": total}, f)


def main():
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--seed", type=int, default=42,
                    help="RNG seed (default 42): same seed = identical stream and --truth")
    ap.add_argument("--out", metavar="FILE", help="write deliveries to a file (never moves the cursor)")
    ap.add_argument("--post", metavar="URL", help="POST deliveries to URL (advances the cursor)")
    ap.add_argument("--truth", action="store_true",
                    help="print ground truth for everything sent so far (or the whole stream if nothing was)")
    ap.add_argument("--next", metavar="X", help="only the next X deliveries (or 'all') from the cursor")
    ap.add_argument("--upto", type=int, metavar="N", help="--truth through the first N deliveries, ignoring the cursor")
    ap.add_argument("--status", action="store_true", help="show how much of the stream has been sent")
    ap.add_argument("--reset", action="store_true", help="forget the cursor and start the stream over")
    ap.add_argument("--concurrency", type=int, default=1,
                    help="max in-flight requests per burst for --post, 1-4 (actual varies 1..N)")
    ap.add_argument("--progress", action="store_true",
                    help="print a tick every 100 deliveries during --post")
    ap.add_argument("--delay", type=float, default=1.0,
                    help="max pause in seconds between bursts for --post, 0-4, default 1 "
                         "(actual varies 0..S; use 0 for a fast local run)")
    args = ap.parse_args()

    if args.reset and os.path.exists(STATE_FILE):
        os.remove(STATE_FILE)
        print("cursor reset - the stream starts over", file=sys.stderr)
    state = load_state()
    if args.status:
        if state:
            print("sent %d of %d deliveries (seed %d), %d remaining"
                  % (state["cursor"], state["total"], state["seed"], state["total"] - state["cursor"]),
                  file=sys.stderr)
        else:
            print("no run in progress - nothing sent yet", file=sys.stderr)
        if not (args.truth or args.out or args.post):
            return
    if not (args.truth or args.out or args.post):
        ap.error("choose --out, --post, --truth, --status and/or --reset")
    if state and state["seed"] != args.seed:
        ap.error("a run with --seed %d is in progress (%d of %d sent); finish it, or pass --reset to start over"
                 % (state["seed"], state["cursor"], state["total"]))
    if args.next is not None and args.next != "all" and not (args.next.isdigit() and int(args.next) > 0):
        ap.error("--next takes a positive integer or 'all'")

    rng = random.Random(args.seed)
    events = build_valid_events(rng)
    deliveries, _ = build_deliveries(events, rng)
    total = len(deliveries)
    if state and state["total"] != total:
        ap.error("the saved run expects %d deliveries but this stream has %d (generator changed?); pass --reset"
                 % (state["total"], total))
    cursor = state["cursor"] if state else 0

    if args.next is not None:
        count = total - cursor if args.next == "all" else int(args.next)
        start, end = cursor, min(cursor + count, total)
    else:
        start, end = 0, total
    batch = deliveries[start:end]

    if args.out:
        with open(args.out, "w") as f:
            f.write("\n".join(batch) + ("\n" if batch else ""))
        print("wrote deliveries %d-%d of %d to %s (cursor unchanged)"
              % (start + 1, end, total, args.out), file=sys.stderr)
    if args.post:
        if not batch:
            print("all %d deliveries already sent - pass --reset to start over" % total, file=sys.stderr)
        else:
            codes = post_stream(args.post, batch, rng,
                                max(1, min(4, args.concurrency)), max(0.0, min(4.0, args.delay)),
                                progress=(start, total) if args.progress else None)
            failed = sum(n for k, n in codes.items() if isinstance(k, str))
            if failed:
                print("%d requests got no HTTP response - cursor NOT advanced (still at %d). "
                      "Fix the endpoint and rerun the same --next; re-delivery is safe, it is only more retries."
                      % (failed, cursor), file=sys.stderr)
                sys.exit(1)
            cursor = end
            save_state(args.seed, cursor, total)
            print("sent deliveries %d-%d of %d (seed %d); %d remaining"
                  % (start + 1, end, total, args.seed, total - end), file=sys.stderr)
    if args.truth:
        if args.upto is not None:
            upto = max(0, min(total, args.upto))
        elif state or args.post:
            upto = cursor
        else:
            upto = total
        brands, stats = truth_from_deliveries(deliveries[:upto])
        print(json.dumps({"seed": args.seed, "through_delivery": upto, "of": total,
                          "brands": brands, "stream_stats": stats}, indent=2))


if __name__ == "__main__":
    main()
