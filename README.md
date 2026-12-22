# Retention pipeline: webhook → Postgres → metrics

One Python process, one Postgres database.

```
POST /webhook ──> raw_deliveries ──derive──> delivery_outcomes   (what became of every delivery)
                  (append-only,              events              (valid, deduplicated)
                   exact bytes)              customer_summary
                                             brand_daily ──> sql/q1..q3.sql, reconcile
```

## Setup

Needs Python 3.10+ and Docker (or any Postgres 14+: set `DATABASE_URL`).

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
docker compose up -d --wait        # Postgres 16 on localhost:5433
```

## Run

| | |
|---|---|
| **Ingest** | `python -m retention serve` (http://localhost:8000/webhook; creates the schema itself) |
| **Derive** | `python -m retention derive` |
| **Reconcile** | `python -m retention reconcile` (exit code 1 if any check fails) |
| **Tests** | `python -m pytest -q` (needs Postgres; uses its own `<db>_test` database) |
| Start over | `python -m retention reset --yes && python generate_events.py --reset` |

A full run, with the server running in another terminal:

```bash
python generate_events.py --post http://localhost:8000/webhook --next 300 --delay 0 --concurrency 4 --seed 7
python -m retention derive && python -m retention reconcile
# repeat with --next 300, or --next all
```

Reconcile runs `generate_events.py --truth` itself and picks up the seed from the generator's
cursor file in the current directory. Use `--state-dir DIR` if the generator ran elsewhere, or
`--truth-file FILE` for saved output.

SQL answers: `docker compose exec -T db psql -U retention < sql/q1.sql` (same for `q2`, `q3`).
Run derive first.

## Decisions worth knowing

- **The endpoint only stores.** It commits the raw bytes, then answers 200. If the commit fails it
  answers 503, so a real sender retries. Validation and deduplication live in derive, where a bug
  can be fixed and replayed. Malformed bodies get a 200 with `"valid": false` and a reason:
  we have the delivery, and retrying the same bytes cannot help.
- **Derive is a full rebuild in one transaction.** A late order or refund can change any past day.
  Rebuilding makes re-runs and slices correct by construction, and it takes under a second here.
  Readers see the old build until the new one commits.
- **"First delivery wins" means first *valid* delivery**, by `raw_id`. A malformed body does not use
  up an `event_id`. If two conflicting payloads for one id arrive in the same concurrent burst,
  whichever is stored first wins; the other is recorded as `conflicting_duplicate`.
- **A refund counts once an order with the same brand and `order_id` exists.** Until then it is in
  the `pending_refunds` view. It is dated on the day of the refund, so `brand_daily` can show a day
  with negative net revenue.
- **Days and months are UTC**, matching `occurred_at`. These brands are Indian, so a product would
  probably want IST days. That is a question for whoever reads the numbers.
- **Stricter than the generator's own validator in two places:** the currency must be `INR`, and
  amounts are capped at 10¹² rupees. The generator never sends either case.

## What reconcile proves

1. **raw vs `--truth`**: nothing lost, and the same duplicates, conflicts, malformed, pending refunds and brand totals.
2. **derived vs raw**: every row and column of every table, against a separate recomputation in
   plain Python that shares no SQL with derive. It also fails if derive has not seen the latest deliveries.
3. **derived vs `--truth`**: brand totals compared directly.

If a slice was re-sent after a failure, raw holds more deliveries than `--truth` knows about. Reconcile
says so and treats the per-kind counts as minimums; distinct events and revenue must still match exactly.
Hand-made `curl` events are not in `--truth`, so they make it fail, as they should.

## Why these tests and not others

The biggest risk here is not a crash. It is a plausible number that is wrong. So each test guards one way that could happen:

- **Delivery pattern changes the numbers**: slices in concurrent bursts, with derive after each, must equal one sequential run (two seeds, real HTTP).
- **Something is dropped silently**: hostile bodies are stored byte for byte, each with a reason, and the endpoint never acknowledges what it could not store.
- **Something is counted twice or too early**: first-delivery-wins, a refund before its order, an `order_id` used twice.
- **A number lands on the wrong day**: UTC boundary under an IST session.
- **Reconcile itself is broken**: six deliberate corruptions, from one rupee off to a lost event. Each must fail the right check.
- **The SQL is subtly off**: q1–q3 on a data set worked out by hand, including a gap of exactly 30 days.

Left out on purpose: framework behaviour, the CLI, the generator (it has its own tests) and load tests (the volume is tiny).

## Cut for time, and what I would do next

- **Authenticate the webhook** (signature check per brand). Right now anyone who can reach it can write.
- **Incremental derive.** Record which customers and days each new delivery touches, and rebuild only those. Worth it when a full rebuild gets slow, not before.
- **Alerts** on malformed rate, on refunds pending longer than N days, and on reconcile failures.
- **Business sanity checks** that are valid by the rules but suspicious: refunds larger than the order, one `order_id` placed twice.
- **Known limit:** if a slice fails halfway and is re-sent, a conflicting duplicate could land before
  its original. It would then be the first delivery we saw and would win. Reconcile would report the difference.

**Hours spent:** TODO (Ravi)
