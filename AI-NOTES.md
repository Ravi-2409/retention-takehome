# AI notes

Used Claude (Anthropic) to draft the first version of this repo — schema, ingest, derive,
reconcile, SQL, tests, README and DESIGN.md — and to run it against the generator (multiple
seeds, injected bugs, a mid-stream kill) before I reviewed it.

**My own review and changes:** Read through the generated code (schema, ingest, derive, reconcile,
SQL, tests) rather than taking it on faith. Before committing I ran the full loop myself: brought
up Postgres via `docker compose`, started the server, posted a batch of generated events, and ran
`derive` + `reconcile` to confirm a clean pass (14/14 checks). Then did some manual sanity-testing
beyond the generator:
- Sent hand-crafted `curl` requests to `/webhook`, including deliberately malformed ones (wrong
  field name, wrong nesting, string instead of int `amount`), to confirm the endpoint always
  stores and returns 200 with a `reason`, never silently drops a bad body.
- Posted a valid hand-made event, re-ran `derive`, and checked that `reconcile` correctly fails and
  pinpoints the exact brand/metric drift (revenue, orders, unique customers) instead of passing
  silently — matching what the README claims it should do.
- Reset the database and generator cursor and regenerated the same seed to confirm it returns to a
  clean, fully-passing state.
- Ran the full `pytest` suite (20 passed) and the three SQL answers (`q1`–`q3`) directly against
  Postgres.
