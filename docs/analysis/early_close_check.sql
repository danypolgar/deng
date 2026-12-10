-- Robustness check: are the horizons biased because an early close depends on the outcome?
-- Run in the BigQuery console or with: bq query --use_legacy_sql=false < docs/analysis/early_close_check.sql
-- Results of 2026-12-10: README section 6, "Does the horizon reference bias the results?".

-- Q1. Exposure: in-scope markets that closed more than a day before their scheduled end
--     (decision_time = the close for them), and how they resolved.
SELECT IF(GROUPING(m.category) = 1, 'all', m.category) AS category,
       m.closed_early,
       COUNT(*)                                                         AS markets,
       ROUND(AVG(m.outcome), 3)                                         AS yes_rate,
       ROUND(AVG(TIMESTAMP_DIFF(m.end_time, m.closed_time, HOUR)) / 24, 1) AS avg_days_close_before_end
  FROM (SELECT *, end_time IS NOT NULL AND closed_time < TIMESTAMP_SUB(end_time, INTERVAL 1 DAY) AS closed_early
          FROM marts.dim_market) m
 GROUP BY GROUPING SETS ((m.category, m.closed_early), (m.closed_early))
 ORDER BY category, closed_early;

-- Q2. The headline results measured two ways: same markets, same daily prices, same 3-day staleness rule.
--   current   : horizons before decision_time = LEAST(end, close), as fct_market_snapshot does.
--               A Yes market that closes early is measured just before its event: selection on the future.
--   sched_end : horizons before the scheduled end for every market. A market counts at a horizon only
--               if it was still open then: selection on what was known at that time, not on the future.
-- 'current' should reproduce the README results (small differences: fct_price_daily keeps one price per day).
WITH ref AS (
  SELECT 'current' AS method, d.market_id, d.outcome, hd AS horizon_days,
         TIMESTAMP_SUB(d.decision_time, INTERVAL hd DAY) AS horizon_ts
    FROM marts.dim_market d, UNNEST([30, 7, 1]) AS hd
  UNION ALL
  SELECT 'sched_end', d.market_id, d.outcome, hd,
         TIMESTAMP_SUB(COALESCE(d.end_time, d.closed_time), INTERVAL hd DAY)
    FROM marts.dim_market d, UNNEST([30, 7, 1]) AS hd
   WHERE d.closed_time > TIMESTAMP_SUB(COALESCE(d.end_time, d.closed_time), INTERVAL hd DAY)
),
snap AS (
  SELECT r.method, r.market_id, r.horizon_days, r.outcome,
         ARRAY_AGG(p.implied_prob ORDER BY p.price_ts DESC LIMIT 1)[OFFSET(0)] AS implied_prob
    FROM ref r
    JOIN marts.fct_price_daily p
      ON p.market_id = r.market_id
     AND p.price_ts <  r.horizon_ts
     AND p.price_ts >= TIMESTAMP_SUB(r.horizon_ts, INTERVAL 3 DAY)
   GROUP BY 1, 2, 3, 4
),
bucketed AS (
  SELECT *, LEAST(FLOOR(ROUND(implied_prob * 10, 9)) / 10, 0.9) AS prob_bucket FROM snap
),
calibration AS (   -- market-weighted mean |gap| over the 10 buckets, as in the README
  SELECT method, horizon_days, ROUND(SUM(n * ABS(gap)) / SUM(n), 3) AS calibration_error
    FROM (SELECT method, horizon_days, prob_bucket, COUNT(*) AS n, AVG(outcome) - AVG(implied_prob) AS gap
            FROM bucketed GROUP BY 1, 2, 3)
   GROUP BY 1, 2
)
SELECT b.method, b.horizon_days,
       COUNT(*)                                                      AS snapshots,
       ANY_VALUE(c.calibration_error)                                AS calibration_error,
       ROUND(AVG(POW(b.implied_prob - b.outcome, 2)), 3)             AS brier,
       ROUND(AVG(b.implied_prob), 3)                                 AS mean_price,
       ROUND(AVG(b.outcome), 3)                                      AS yes_rate,
       COUNTIF(b.implied_prob < 0.1)                                 AS longshots,
       ROUND(AVG(IF(b.implied_prob < 0.1, b.implied_prob, NULL)), 3) AS longshot_price,
       ROUND(AVG(IF(b.implied_prob < 0.1, b.outcome, NULL)), 3)      AS longshot_happened
  FROM bucketed b
  JOIN calibration c USING (method, horizon_days)
 GROUP BY 1, 2
 ORDER BY horizon_days DESC, method;
