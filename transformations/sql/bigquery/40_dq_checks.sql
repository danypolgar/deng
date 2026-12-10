-- Data-quality checks: one row per check with the number of failing rows.
-- ${dim}, ${fct}, ${price} are the tables under test: the candidates in `staging` during
-- `transform` (write-audit-publish), the published tables in `marts` during `dq-check`.
-- severity 'error': not published / exit 1. 'warn': reported only.

SELECT 'snapshot_grain_unique' AS check_name, 'error' AS severity,
       COUNT(*) - COUNT(DISTINCT FORMAT('%s|%d', market_id, horizon_days)) AS failing_rows
  FROM ${fct}
UNION ALL
-- IS NULL too: COUNTIF(NULL NOT BETWEEN ...) would not count a missing value.
SELECT 'snapshot_implied_prob_in_0_1', 'error', COUNTIF(implied_prob IS NULL OR implied_prob NOT BETWEEN 0 AND 1) FROM ${fct}
UNION ALL
SELECT 'snapshot_outcome_is_0_or_1', 'error', COUNTIF(outcome NOT IN (0, 1) OR outcome IS NULL) FROM ${fct}
UNION ALL
-- The price lies before the horizon, the horizon before decision_time, decision_time not after the close.
SELECT 'snapshot_no_lookahead', 'error', COUNTIF(price_ts IS NULL OR horizon_ts IS NULL OR decision_time IS NULL
                                                 OR price_ts >= horizon_ts OR horizon_ts >= decision_time
                                                 OR decision_time > closed_time) FROM ${fct}
UNION ALL
SELECT 'snapshot_horizon_in_allowed_set', 'error', COUNTIF(horizon_days NOT IN (30, 7, 1)) FROM ${fct}
UNION ALL
SELECT 'snapshot_market_in_dim_market', 'error', COUNTIF(d.market_id IS NULL)
  FROM ${fct} f LEFT JOIN ${dim} d USING (market_id)
UNION ALL
SELECT 'dim_market_grain_unique', 'error', COUNT(*) - COUNT(DISTINCT market_id) FROM ${dim}
UNION ALL
SELECT 'dim_market_outcome_is_0_or_1', 'error', COUNTIF(outcome NOT IN (0, 1) OR outcome IS NULL) FROM ${dim}
UNION ALL
SELECT 'price_daily_grain_unique', 'error',
       COUNT(*) - COUNT(DISTINCT FORMAT('%s|%t', market_id, price_date)) FROM ${price}
UNION ALL
SELECT 'price_daily_in_0_1', 'error', COUNTIF(implied_prob IS NULL OR implied_prob NOT BETWEEN 0 AND 1) FROM ${price}
UNION ALL
SELECT 'stg_price_in_0_1', 'error', COUNTIF(price IS NULL OR price NOT BETWEEN 0 AND 1) FROM `${project}.staging.stg_price_history`
UNION ALL
-- stg_markets cross-joins the single settings row; without it every market silently disappears.
SELECT 'scope_settings_single_row', 'error', ABS(COUNT(*) - 1) FROM `${project}.staging.scope_settings`
UNION ALL
-- Volume: the marts are rebuilt from the whole append-only lake, so they should only grow.
-- A drop of more than 20 % against the last successful publish means lost input or broken
-- parsing; the candidates are then not published. failing_rows = rows missing against that
-- publish. Only meaningful in `transform`: during `dq-check` the last publish is the current one.
SELECT 'snapshot_row_count_drop_over_20pct', 'error', IF(cur < 0.8 * prev, prev - cur, 0)
  FROM (SELECT (SELECT COUNT(*) FROM ${fct}) AS cur,
               (SELECT records_loaded FROM `${project}.raw.ingestion_log`
                 WHERE step = 'transform' AND status = 'success'
                 ORDER BY finished_at DESC LIMIT 1) AS prev)
UNION ALL
-- Freshness: with a daily schedule the newest closed market is less than 48 h old. Older means
-- the schedule or the ingestion stopped. Reported only (the data itself is correct).
-- failing_rows = age of the newest market in hours.
SELECT 'freshness_newest_market_older_than_48h', 'warn',
       IFNULL(IF(MAX(closed_time) < TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 48 HOUR),
                 TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), MAX(closed_time), HOUR), 0), 0)
  FROM `${project}.staging.stg_markets`
UNION ALL
SELECT 'in_scope_market_without_price_history', 'warn', COUNTIF(f.market_id IS NULL)
  FROM `${project}.staging.stg_markets` m
  LEFT JOIN `${project}.staging.stg_price_fetches` f USING (market_id)
 WHERE m.in_scope
UNION ALL
SELECT 'in_scope_market_with_empty_price_history', 'warn', COUNTIF(f.point_count = 0)
  FROM `${project}.staging.stg_markets` m
  JOIN `${project}.staging.stg_price_fetches` f USING (market_id)
 WHERE m.in_scope
UNION ALL
SELECT 'in_scope_market_without_any_snapshot', 'warn', COUNTIF(s.market_id IS NULL)
  FROM `${project}.staging.stg_markets` m
  JOIN `${project}.staging.stg_price_fetches` f USING (market_id)
  LEFT JOIN (SELECT DISTINCT market_id FROM ${fct}) s USING (market_id)
 WHERE m.in_scope
