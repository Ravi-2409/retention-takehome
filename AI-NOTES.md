# AI notes

**Tool:** Claude (Anthropic), in a chat session with a Linux sandbox and a real Postgres 16.

**What it did:** given the assignment and the generator, Claude wrote the first complete version of
everything in this repo: schema, ingest, derive, reconcile, SQL, tests, README and DESIGN.md.
Those commits carry `Authored-by: Claude`. `generate_events.py` and `test_generate_events.py` are
the files supplied with the assignment, unchanged.

**How that version was checked, also by Claude:**
- 41 generator seeds, half of them cut at a random point in the stream, all reconciled.
- q1–q3 compared with a separate Python calculation on the same 41 streams.
- Nine bugs put into the code one at a time (UTC conversion removed, currency check disabled, 503 turned into 200, …). The tests failed for all nine.
- Server killed with `kill -9` mid-stream, stream re-sent with derive jobs running alongside, then reconciled.

**Not checked there:** `docker compose up`. The sandbox had no Docker daemon, so only the compose file's syntax was validated.

**My own review and changes:** TODO (Ravi)
