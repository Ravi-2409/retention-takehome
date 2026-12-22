-- Q1. Cohort retention triangle.
-- For each cohort (month of a customer's first order) and month offset: how many of the
-- cohort's customers placed at least one order in that month.
--
-- Assumptions
--   * A customer is (brand_id, customer_id). The triangle covers all brands together; add
--     brand_id to every SELECT and GROUP BY for one triangle per brand.
--   * Months are UTC calendar months of occurred_at (not of delivery time).
--   * An order counts as an order even if it was refunded later.
--   * Offsets with nobody active are shown as 0. Offsets beyond the last month in the data
--     are left out: they have not happened yet, and a 0 there would read as churn.
--   * Offset 0 is 100% by definition. The last calendar month may be incomplete, which
--     understates the last cell of every row.
WITH activity AS (
    SELECT DISTINCT brand_id, customer_id,
           date_trunc('month', occurred_at AT TIME ZONE 'UTC') AS month
    FROM events
    WHERE type = 'order_placed'
), cohorts AS (
    SELECT brand_id, customer_id, min(month) AS cohort
    FROM activity
    GROUP BY brand_id, customer_id
), sizes AS (
    SELECT cohort, count(*) AS cohort_size FROM cohorts GROUP BY cohort
), grid AS (
    SELECT s.cohort, s.cohort_size, m.month
    FROM sizes s
    CROSS JOIN LATERAL generate_series(s.cohort, (SELECT max(month) FROM activity),
                                       interval '1 month') AS m(month)
), active AS (
    SELECT c.cohort, a.month, count(*) AS customers
    FROM cohorts c JOIN activity a USING (brand_id, customer_id)
    GROUP BY c.cohort, a.month
)
SELECT to_char(g.cohort, 'YYYY-MM') AS cohort_month,
       g.cohort_size,
       (12 * (extract(year FROM g.month) - extract(year FROM g.cohort))
           + extract(month FROM g.month) - extract(month FROM g.cohort))::int AS month_offset,
       coalesce(a.customers, 0) AS customers_ordering,
       round(100.0 * coalesce(a.customers, 0) / g.cohort_size, 1) AS pct_of_cohort
FROM grid g
LEFT JOIN active a USING (cohort, month)
ORDER BY g.cohort, g.month;
