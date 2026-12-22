-- Q3. Days between first and second order: median and p90 per brand.
--
-- Assumptions
--   * Only customers who have a second order are included; the rest have no gap to measure.
--     repeat_customers and all_customers show how large that group is.
--   * Days are fractional (elapsed seconds / 86400), and percentile_cont interpolates.
--   * Refunded orders still count as orders.
--
-- Why would the average mislead?
--   Gaps between orders are right-skewed: most repeaters come back within a few weeks and a
--   few come back after months. Those few pull the mean above what a typical customer does,
--   so a "remind them on the average day" campaign fires after most repeaters have already
--   returned. mean_days and pct_back_by_mean are included to show the effect.
--   No statistic here fixes a second problem: anyone who has not reordered YET is missing,
--   so all of these figures (p90 most of all) lean low for recently acquired customers.
WITH ranked AS (
    SELECT brand_id, customer_id, occurred_at,
           row_number() OVER (PARTITION BY brand_id, customer_id
                              ORDER BY occurred_at, event_id) AS n
    FROM events
    WHERE type = 'order_placed'
), gaps AS (
    SELECT brand_id, customer_id,
           (extract(epoch FROM min(occurred_at) FILTER (WHERE n = 2)
                             - min(occurred_at) FILTER (WHERE n = 1)) / 86400)::float8 AS days
    FROM ranked
    GROUP BY brand_id, customer_id
), stats AS (
    SELECT brand_id, count(*) AS all_customers, count(days) AS repeat_customers,
           percentile_cont(0.5) WITHIN GROUP (ORDER BY days) AS median_days,
           percentile_cont(0.9) WITHIN GROUP (ORDER BY days) AS p90_days,
           avg(days) AS mean_days
    FROM gaps
    GROUP BY brand_id
)
SELECT s.brand_id, s.all_customers, s.repeat_customers,
       round(s.median_days::numeric, 1) AS median_days,
       round(s.p90_days::numeric, 1) AS p90_days,
       round(s.mean_days::numeric, 1) AS mean_days,
       round(100.0 * (SELECT count(*) FROM gaps g
                      WHERE g.brand_id = s.brand_id AND g.days <= s.mean_days)
                   / nullif(s.repeat_customers, 0), 0) AS pct_back_by_mean
FROM stats s
ORDER BY s.brand_id;
