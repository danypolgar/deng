-- Published curated tables. Created empty from the build views the first time; the transform
-- replaces their contents in one transaction after the data-quality checks pass (gcp.py).
--
-- Partitioning and clustering follow the analyst's queries (README section 6):
--  * filters on the close period  -> partition by month of closed_date / price_date
--    (monthly, not daily: a day holds only ~30-100 markets, daily partitions would be tiny)
--  * GROUP BY / filter on category and horizon -> cluster by category, horizon_days
--  * one market's trajectory      -> fct_price_daily clustered by market_id

CREATE TABLE IF NOT EXISTS `${project}.marts.dim_market`
CLUSTER BY category, market_id
OPTIONS (description = 'Dimension. Grain: one in-scope binary market.')
AS SELECT * FROM `${project}.staging.build_dim_market` WHERE FALSE;

CREATE TABLE IF NOT EXISTS `${project}.marts.fct_market_snapshot`
PARTITION BY DATE_TRUNC(closed_date, MONTH)
CLUSTER BY category, horizon_days
OPTIONS (description = 'Fact. Grain: one in-scope market x horizon (30/7/1 days before decision_time). Core table for calibration.')
AS SELECT * FROM `${project}.staging.build_fct_market_snapshot` WHERE FALSE;

CREATE TABLE IF NOT EXISTS `${project}.marts.fct_price_daily`
PARTITION BY DATE_TRUNC(price_date, MONTH)
CLUSTER BY market_id
OPTIONS (description = 'Fact. Grain: one in-scope market x day. Daily Yes price (implied probability).')
AS SELECT * FROM `${project}.staging.build_fct_price_daily` WHERE FALSE;

-- Columns added after the first release: tables created before get them here (publishing
-- inserts by column name, so the column position does not matter).
ALTER TABLE `${project}.marts.dim_market` ADD COLUMN IF NOT EXISTS decision_time TIMESTAMP;
ALTER TABLE `${project}.marts.fct_market_snapshot` ADD COLUMN IF NOT EXISTS decision_time TIMESTAMP;
ALTER TABLE `${project}.marts.fct_market_snapshot`
  SET OPTIONS (description = 'Fact. Grain: one in-scope market x horizon (30/7/1 days before decision_time). Core table for calibration.');

-- Calibration summary for the analyst. Grain: one category x horizon x 10% probability bucket,
-- plus category = 'all' rows that pool every category. A view: it is tiny and always current.
CREATE OR REPLACE VIEW `${project}.marts.mart_calibration_summary`
OPTIONS (description = 'Calibration by category x horizon x probability bucket (category = all pools every category)')
AS
SELECT
    -- f.category (not the alias): in BigQuery GROUP BY would otherwise bind to the output alias.
    IF(GROUPING(f.category) = 1, 'all', f.category) AS category,
    f.horizon_days,
    f.prob_bucket,
    COUNT(*)                                         AS market_count,
    ROUND(AVG(f.implied_prob), 4)                    AS mean_implied_prob,
    ROUND(AVG(f.outcome), 4)                         AS observed_frequency,
    ROUND(AVG(f.outcome) - AVG(f.implied_prob), 4)   AS calibration_gap,   -- > 0: happened more often than priced
    ROUND(AVG(f.squared_error), 4)                   AS brier_score
FROM `${project}.marts.fct_market_snapshot` f
GROUP BY GROUPING SETS ((f.category, f.horizon_days, f.prob_bucket), (f.horizon_days, f.prob_bucket));
