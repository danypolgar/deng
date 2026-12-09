-- Build views for the curated tables. The transform materialises each view into a candidate
-- table in `staging`, checks the candidates (40_dq_checks.sql) and only then publishes them to
-- `marts` (30_marts.sql + gcp.py). The view is the single definition of each table's columns.

-- Dimension. Grain: one in-scope market (binary Yes/No, cleanly resolved, politics/crypto/economics).
CREATE OR REPLACE VIEW `${project}.staging.build_dim_market` AS
SELECT
    market_id,
    event_id,
    event_title,
    question,
    slug,
    condition_id,
    category,
    tags,
    start_time,
    end_time,
    closed_time,
    DATE(closed_time)    AS closed_date,
    decision_time,       -- scheduled end or close, whichever comes first: reference of the horizons
    ROUND(days_open, 2)  AS days_open,
    volume_usd,
    neg_risk,
    yes_token_id,
    outcome               -- 1 = resolved Yes, 0 = resolved No
FROM `${project}.staging.stg_markets`
WHERE in_scope;


-- Fact. Grain: one in-scope market x one horizon (30, 7 or 1 days before decision_time =
-- the scheduled end or the close, whichever comes first; see 10_staging.sql).
-- implied_prob is the last Yes price strictly BEFORE the horizon (no look-ahead); prices more
-- than 3 days older than the horizon count as missing and the row is left out.
-- category and closed_date are copied from dim_market on purpose: they are the partition and
-- cluster keys, so the analyst's usual filters prune data without a join.
CREATE OR REPLACE VIEW `${project}.staging.build_fct_market_snapshot` AS
WITH horizons AS (
    SELECT m.market_id, m.category, m.closed_time, m.decision_time, m.outcome, m.volume_usd, horizon_days,
           TIMESTAMP_SUB(m.decision_time, INTERVAL horizon_days DAY) AS horizon_ts
      FROM `${project}.staging.stg_markets` m
     CROSS JOIN UNNEST([30, 7, 1]) AS horizon_days
     WHERE m.in_scope
),
last_price AS (
    SELECT h.market_id, h.horizon_days,
           ARRAY_AGG(STRUCT(p.price_ts, p.price) ORDER BY p.price_ts DESC LIMIT 1)[OFFSET(0)] AS lp
      FROM horizons h
      JOIN `${project}.staging.stg_price_history` p
        ON p.market_id = h.market_id
       AND p.price_ts <  h.horizon_ts
       AND p.price_ts >= TIMESTAMP_SUB(h.horizon_ts, INTERVAL 3 DAY)
     GROUP BY h.market_id, h.horizon_days
)
SELECT
    h.market_id,
    h.horizon_days,
    h.category,
    DATE(h.closed_time)                                                AS closed_date,
    h.closed_time,
    h.decision_time,
    h.horizon_ts,
    lp.lp.price_ts                                                     AS price_ts,
    ROUND(TIMESTAMP_DIFF(h.horizon_ts, lp.lp.price_ts, SECOND) / 3600.0, 2) AS staleness_hours,
    lp.lp.price                                                        AS implied_prob,
    LEAST(FLOOR(ROUND(lp.lp.price * 10, 9)) / 10, 0.9)                 AS prob_bucket,   -- 0.0, 0.1, ..., 0.9
    h.outcome,
    POW(lp.lp.price - h.outcome, 2)                                    AS squared_error, -- averages to the Brier score
    h.volume_usd,
    CURRENT_TIMESTAMP()                                                AS built_at
FROM horizons h
JOIN last_price lp USING (market_id, horizon_days);


-- Fact. Grain: one in-scope market x one calendar day (UTC) with a price. If the CLOB series
-- has several points on one day, the last one is kept. For trajectories and ML features.
CREATE OR REPLACE VIEW `${project}.staging.build_fct_price_daily` AS
SELECT
    p.market_id,
    DATE(p.price_ts)                                                     AS price_date,
    ARRAY_AGG(p.price_ts ORDER BY p.price_ts DESC LIMIT 1)[OFFSET(0)]    AS price_ts,
    ARRAY_AGG(p.price ORDER BY p.price_ts DESC LIMIT 1)[OFFSET(0)]       AS implied_prob,
    ANY_VALUE(m.category)                                                AS category,
    ANY_VALUE(DATE_DIFF(DATE(m.closed_time), DATE(p.price_ts), DAY))     AS days_to_close
FROM `${project}.staging.stg_price_history` p
JOIN `${project}.staging.stg_markets` m
  ON m.market_id = p.market_id AND m.in_scope
GROUP BY p.market_id, DATE(p.price_ts);
