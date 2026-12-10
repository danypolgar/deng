-- Data-quality checks. One row per check with the number of failing rows.
-- severity 'error': `transform` does not publish the rebuilt marts (rollback) and fails;
-- `dq-check` also exits 1. '   warn' is reported only.

create or replace view marts.dq_results as
select 'snapshot_grain_unique' as check_name, 'error' as severity,
       count(*) - count(distinct (market_id, horizon_days)) as failing_rows
  from marts.fct_market_snapshot
union all
select 'snapshot_implied_prob_in_0_1', 'error', count(*)
  from marts.fct_market_snapshot where implied_prob is null or implied_prob not between 0 and 1
union all
select 'snapshot_outcome_is_0_or_1', 'error', count(*)
  from marts.fct_market_snapshot where outcome not in (0, 1)
union all
select 'snapshot_no_lookahead', 'error', count(*)
  from marts.fct_market_snapshot
 where price_ts >= horizon_ts or decision_time is null or horizon_ts >= decision_time
    or decision_time > closed_time
union all
select 'snapshot_horizon_in_allowed_set', 'error', count(*)
  from marts.fct_market_snapshot where horizon_days not in (30, 7, 1)
union all
select 'stg_price_in_0_1', 'error', count(*)
  from staging.stg_price_history where price is null or price not between 0 and 1
union all
-- stg_markets cross-joins the single settings row; without it every market silently disappears.
select 'scope_settings_single_row', 'error', abs(count(*) - 1)
  from staging.scope_settings
union all
-- Volume: the marts are rebuilt from the whole append-only raw layer, so they should only grow.
-- A drop of more than 20 % against the last successful publish means lost input or broken
-- parsing; the rebuild is then not published. failing_rows = rows missing against that publish.
-- Only meaningful in `transform`: during `dq-check` the last publish is the current one.
select 'snapshot_row_count_drop_over_20pct', 'error',
       case when cur < 0.8 * prev then prev - cur else 0 end
  from (select (select count(*) from marts.fct_market_snapshot) as cur,
               (select records_loaded from raw.ingestion_log
                 where step = 'transform' and status = 'success'
                 order by log_id desc limit 1) as prev) t
union all
-- Freshness: with a daily schedule the newest closed market is less than 48 h old. Older means
-- the schedule or the ingestion stopped. Reported only (the data itself is correct).
-- failing_rows = age of the newest market in hours.
select 'freshness_newest_market_older_than_48h', 'warn',
       coalesce(case when max(closed_time) < now() - interval '48 hours'
                     then floor(extract(epoch from now() - max(closed_time)) / 3600)::bigint end, 0)
  from staging.stg_markets
union all
select 'in_scope_market_without_price_history', 'warn', count(*)
  from staging.stg_markets m
 where m.in_scope and not exists (select 1 from raw.price_history p where p.market_id = m.market_id)
union all
select 'in_scope_market_with_empty_price_history', 'warn', count(*)
  from staging.stg_markets m join raw.price_history p using (market_id)
 where m.in_scope and p.point_count = 0
union all
select 'in_scope_market_without_any_snapshot', 'warn', count(*)
  from staging.stg_markets m
 where m.in_scope
   and exists (select 1 from raw.price_history p where p.market_id = m.market_id)
   and not exists (select 1 from marts.fct_market_snapshot s where s.market_id = m.market_id);
