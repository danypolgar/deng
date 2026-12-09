-- BigQuery staging layer: parse, type, deduplicate and scope the raw lake data. Views, so
-- they always reflect the lake. Same rules as transformations/sql/10_staging.sql (PostgreSQL);
-- tests/test_bigquery_sql.py checks that both files use the same tag map.
-- staging.scope_settings is written by the pipeline (gcp.py) before this file runs.

-- Controlled category vocabulary: lower-case Gamma tag label -> category (priority 1 wins over 3).
CREATE OR REPLACE TABLE `${project}.staging.tag_category` AS
SELECT * FROM UNNEST(
    ARRAY<STRUCT<tag_label STRING, category STRING, priority INT64>>[
        ('crypto', 'crypto', 1),
        ('crypto prices', 'crypto', 1),
        ('bitcoin', 'crypto', 1),
        ('ethereum', 'crypto', 1),
        ('solana', 'crypto', 1),
        ('xrp', 'crypto', 1),
        ('ripple', 'crypto', 1),
        ('memecoins', 'crypto', 1),
        ('token launch', 'crypto', 1),
        ('crypto listings', 'crypto', 1),
        ('economy', 'economics', 2),
        ('economics', 'economics', 2),
        ('finance', 'economics', 2),
        ('macro indicators', 'economics', 2),
        ('inflation', 'economics', 2),
        ('cpi', 'economics', 2),
        ('us cpi', 'economics', 2),
        ('fed', 'economics', 2),
        ('fed rates', 'economics', 2),
        ('global rates', 'economics', 2),
        ('treasuries', 'economics', 2),
        ('stocks', 'economics', 2),
        ('equities', 'economics', 2),
        ('commodities', 'economics', 2),
        ('oil', 'economics', 2),
        ('gold', 'economics', 2),
        ('silver', 'economics', 2),
        ('housing', 'economics', 2),
        ('business', 'economics', 2),
        ('politics', 'politics', 3),
        ('elections', 'politics', 3),
        ('global elections', 'politics', 3),
        ('world elections', 'politics', 3),
        ('geopolitics', 'politics', 3),
        ('trump', 'politics', 3),
        ('trump presidency', 'politics', 3),
        ('military actions', 'politics', 3),
        ('peace deal', 'politics', 3)
    ]
);


-- One row per market (latest record in the lake), parsed and typed, with the scope decision.
CREATE OR REPLACE VIEW `${project}.staging.stg_markets` AS
WITH latest AS (
    SELECT * EXCEPT (rn)
      FROM (
        SELECT m.*, ROW_NUMBER() OVER (PARTITION BY market_id ORDER BY ingested_at DESC, ingest_date DESC) AS rn
          FROM `${project}.raw.markets` m
         WHERE market_id IS NOT NULL
      )
     WHERE rn = 1
),
parsed AS (
    SELECT
        market_id,
        JSON_VALUE(payload, '$.question')                                    AS question,
        JSON_VALUE(payload, '$.slug')                                        AS slug,
        JSON_VALUE(payload, '$.conditionId')                                 AS condition_id,
        JSON_VALUE(payload, '$.events[0].id')                                AS event_id,
        JSON_VALUE(payload, '$.events[0].title')                             AS event_title,
        SAFE.TIMESTAMP(NULLIF(JSON_VALUE(payload, '$.startDate'), ''))       AS start_time,
        SAFE.TIMESTAMP(NULLIF(JSON_VALUE(payload, '$.endDate'), ''))         AS end_time,
        closed_time,
        SAFE_CAST(JSON_VALUE(payload, '$.volumeNum') AS FLOAT64)             AS volume_usd,
        COALESCE(SAFE_CAST(JSON_VALUE(payload, '$.negRisk') AS BOOL), FALSE) AS neg_risk,
        JSON_VALUE(payload, '$.umaResolutionStatus')                         AS resolution_status,
        -- these three fields are JSON arrays encoded as strings inside the JSON
        JSON_VALUE_ARRAY(SAFE.PARSE_JSON(NULLIF(JSON_VALUE(payload, '$.outcomes'), '')))      AS outcomes,
        JSON_VALUE_ARRAY(SAFE.PARSE_JSON(NULLIF(JSON_VALUE(payload, '$.outcomePrices'), ''))) AS outcome_prices,
        JSON_VALUE_ARRAY(SAFE.PARSE_JSON(NULLIF(JSON_VALUE(payload, '$.clobTokenIds'), '')))  AS clob_token_ids,
        ARRAY(
            SELECT LOWER(JSON_VALUE(t, '$.label'))
              FROM UNNEST(JSON_QUERY_ARRAY(payload, '$.tags')) AS t
        )                                                                    AS tags,
        ingested_at
    FROM latest
),
categories AS (   -- category of the highest-priority matching tag
    SELECT p.market_id, ARRAY_AGG(tc.category ORDER BY tc.priority LIMIT 1)[OFFSET(0)] AS category
      FROM parsed p
     CROSS JOIN UNNEST(p.tags) AS tag
      JOIN `${project}.staging.tag_category` tc ON tc.tag_label = tag
     GROUP BY p.market_id
),
enriched AS (
    SELECT
        p.*,
        TO_JSON_STRING(p.outcomes) = '["Yes","No"]'                          AS is_yes_no,
        IF(TO_JSON_STRING(p.outcomes) = '["Yes","No"]', p.clob_token_ids[SAFE_OFFSET(0)], NULL) AS yes_token_id,
        CASE TO_JSON_STRING(p.outcome_prices)
            WHEN '["1","0"]' THEN 1
            WHEN '["0","1"]' THEN 0
        END                                                                  AS outcome,   -- NULL = not a clean 0/1 resolution
        EXISTS (SELECT 1 FROM UNNEST(p.tags) AS t WHERE t IN ('sports', 'esports')) AS is_sports,
        COALESCE(c.category, 'other')                                        AS category,
        -- Reference time of the horizons: the scheduled end (endDate) or the close, whichever
        -- comes first. closedTime is often weeks after the event (e.g. elections that close
        -- after certification), when the outcome is already known. Never later than the close,
        -- so it cannot add look-ahead; no endDate -> the close.
        LEAST(p.closed_time, COALESCE(p.end_time, p.closed_time))           AS decision_time,
        TIMESTAMP_DIFF(LEAST(p.closed_time, COALESCE(p.end_time, p.closed_time)), p.start_time, SECOND)
            / 86400.0                                                        AS days_open   -- open before decision_time
    FROM parsed p
    LEFT JOIN categories c USING (market_id)
),
scoped AS (
    SELECT
        e.market_id, e.event_id, e.event_title, e.question, e.slug, e.condition_id,
        e.category, e.tags, e.start_time, e.end_time, e.closed_time, e.decision_time, e.days_open,
        e.volume_usd, e.neg_risk, e.resolution_status, e.outcomes, e.outcome_prices,
        e.yes_token_id, e.outcome,
        -- Scope rules (README section 3). Order matters: the first failing rule is reported.
        CASE
            WHEN NOT COALESCE(e.is_yes_no, FALSE)                         THEN 'not_binary_yes_no'
            WHEN e.is_sports                                              THEN 'sports'
            WHEN e.category = 'other'                                     THEN 'out_of_scope_category'
            WHEN e.resolution_status IS DISTINCT FROM 'resolved'          THEN 'not_resolved'
            WHEN e.outcome IS NULL                                        THEN 'unclean_resolution'
            WHEN COALESCE(e.volume_usd, 0) < cfg.min_volume_usd           THEN 'low_volume'
            WHEN e.days_open IS NULL OR e.days_open < cfg.min_days_open   THEN 'open_less_than_30_days'
            WHEN e.yes_token_id IS NULL                                   THEN 'missing_token_id'
        END                                                               AS exclusion_reason,
        e.ingested_at
    FROM enriched e
    CROSS JOIN `${project}.staging.scope_settings` cfg
)
SELECT s.*, s.exclusion_reason IS NULL AS in_scope
FROM scoped s;


-- One row per market: its latest NON-EMPTY price-history fetch (the latest empty one only if
-- every fetch was empty), and how often it was fetched. CLOB sometimes answers an empty history
-- with HTTP 200; a rerun must not replace a good history with that.
CREATE OR REPLACE VIEW `${project}.staging.stg_price_fetches` AS
SELECT * EXCEPT (rn)
  FROM (
    SELECT market_id, token_id, run_id, fetched_at, point_count, payload,
           COUNT(*) OVER (PARTITION BY market_id) AS fetch_attempts,
           ROW_NUMBER() OVER (PARTITION BY market_id
                              ORDER BY point_count > 0 DESC, fetched_at DESC) AS rn
      FROM `${project}.raw.price_history`
     WHERE market_id IS NOT NULL
  )
 WHERE rn = 1;


-- One row per market and price point of its Yes token (latest fetch only).
CREATE OR REPLACE VIEW `${project}.staging.stg_price_history` AS
SELECT
    f.market_id,
    f.token_id,
    TIMESTAMP_SECONDS(CAST(JSON_VALUE(h, '$.t') AS INT64)) AS price_ts,
    CAST(JSON_VALUE(h, '$.p') AS FLOAT64)                  AS price   -- Yes price = implied probability
FROM `${project}.staging.stg_price_fetches` f
CROSS JOIN UNNEST(JSON_QUERY_ARRAY(f.payload, '$.history')) AS h;
