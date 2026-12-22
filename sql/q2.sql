-- Q2. What share of customers placed their second order within 30 days of their first?
--
-- Assumptions
--   * A customer is (brand_id, customer_id); refunded orders still count as orders.
--   * "Within 30 days" means at most 30 x 24 hours, boundary included. Written in hours so
--     that a session time zone with daylight saving cannot shift it.
--   * share_of_all_customers_pct answers the question as asked: one-time buyers are in the
--     denominator.
--   * That figure is biased low, because customers who first ordered in the last 30 days of
--     the data have not had their full 30 days yet. share_of_mature_customers_pct leaves
--     them out, and is the one to compare across periods.
--   * "Now" is the latest order in the data, not the wall clock, so results are repeatable.
WITH ranked AS (
    SELECT brand_id, customer_id, occurred_at,
           row_number() OVER (PARTITION BY brand_id, customer_id
                              ORDER BY occurred_at, event_id) AS n
    FROM events
    WHERE type = 'order_placed'
), per_customer AS (
    SELECT brand_id, customer_id,
           min(occurred_at) FILTER (WHERE n = 1) AS first_at,
           min(occurred_at) FILTER (WHERE n = 2) AS second_at
    FROM ranked
    GROUP BY brand_id, customer_id
), flagged AS (
    SELECT coalesce(second_at <= first_at + interval '720 hours', false) AS repeated,
           first_at + interval '720 hours' <= (SELECT max(occurred_at) FROM ranked) AS mature
    FROM per_customer
)
SELECT count(*) AS customers,
       count(*) FILTER (WHERE repeated) AS repeated_within_30d,
       round(100.0 * count(*) FILTER (WHERE repeated) / nullif(count(*), 0), 1)
           AS share_of_all_customers_pct,
       count(*) FILTER (WHERE mature) AS mature_customers,
       count(*) FILTER (WHERE mature AND repeated) AS mature_repeated_within_30d,
       round(100.0 * count(*) FILTER (WHERE mature AND repeated)
                   / nullif(count(*) FILTER (WHERE mature), 0), 1) AS share_of_mature_customers_pct
FROM flagged;
