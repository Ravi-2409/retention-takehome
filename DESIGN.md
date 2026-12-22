# Custom traits: definition and computation

**Representation.** A trait is data, not code: a small typed expression tree that the UI builds and we validate.

```json
{"brand_id": "brand_01", "trait_id": "big_spender", "version": 3, "type": "boolean",
 "expr": {"op": ">", "left": {"agg": "sum", "field": "order.net_amount", "window": "lifetime"},
                     "right": {"const": 10000, "unit": "INR"}}}
```

- **Closed vocabulary.** Fields come from a catalog we maintain (`order.amount`, `order.occurred_at`, …). Aggregates are a short list (count, sum, min, max, days since), plus windows, filters and comparisons. The UI can only offer what the catalog has, and the server type-checks it again on save.
- **Versions are immutable.** An edit creates a new version, so any stored value can be traced to the exact definition behind it.
- **The meaning is spelled out on save.** Do refunds count? Which time zone? What does "days since last order" return for someone who never ordered? Every default is written into the definition, not left to the compiler.

**Computation.** We compile the tree to parameterised SQL. Brand input only ever becomes bind values, never SQL text, and the compiler adds the `brand_id` filter itself, so a definition cannot reach another tenant's data. Traits for one brand share scans: collect the distinct aggregates they need, compute those once per customer, then evaluate the expressions on top.

Results go to `customer_traits (brand_id, customer_id, trait_id, version, value, as_of)`. As with `derive`, everything can be rebuilt from raw events. A new version is backfilled next to the old one and switched over when complete, so nobody sees half of each. Before saving, the UI shows a preview: how many customers match, and a few examples with the orders behind their value.

At first this is a scheduled full recompute per brand. Later, new events mark customers as dirty and only those are recomputed.

**The hard part: traits change when nothing happens.** "Lifetime spend" changes only when an event arrives. "Days since last order" changes every midnight, for every customer, with no event. A purely event-driven system would serve it stale and look healthy. So I would split each trait in two:

1. **Facts**, which only events can change (`last_order_at`, `lifetime_net`). These are stored and updated on events.
2. **Time**, applied when the trait is read: `now − last_order_at`. It is never stored as a number that goes out of date.

For segments such as "inactive for 30 days", the fact also tells us *when* the answer will flip (`last_order_at + 30 days`). We store that as `next_change_at` and re-evaluate only the customers who are due. Rolling windows ("spend in the last 90 days") work the same way: the next change is when the oldest order leaves the window.

Late data makes this harder. A refund arriving three weeks late can mean a customer was never a big spender, after a campaign has already been sent. We correct the value, but keep the history with `as_of`, so "why did this customer get this message?" always has an answer.

**Keeping it honest.** The approach is the one used in this repo: a second, deliberately simple evaluator recomputes a sample of customers from raw events and compares. A trait that fails is marked as failing in the UI, not served quietly.

**What I would not build first:** free-form formulas, traits that refer to other traits (dependency ordering, cycles), or per-event streaming. Around ten aggregates and good previews should cover most requests, and real usage will show what is missing.
