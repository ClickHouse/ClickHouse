-- Tags: no-fasttest
-- PromQL requires ANTLR4.

SET enable_time_series_table = 1;
SET enable_time_series_aggregate_functions = 1;
SET use_query_cache = 0;
SET use_time_series_rollup_cache = 1;
SET enable_materialized_cte = 1;
SET promql_push_down_label_matchers = 1;
SET log_queries = 1;
SET log_queries_probability = 1;
SET log_profile_events = 1;

CREATE TABLE ts_subexpr ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0;
INSERT INTO ts_subexpr (metric_name, tags, samples) VALUES
    ('a', {'job':'x'}, [(7440,60.), (7500,120.), (7560,180.), (7620,240.), (7680,30.), (7740,90.), (7800,150.), (7860,210.), (7920,270.)]),
    ('a', {'job':'y'}, [(7500,60.), (7560,120.), (7620,180.), (7680,240.), (7740,300.), (7800,360.), (7860,420.), (7920,480.)]),
    ('a', {'job':'z'}, [(7500,20.), (7560,30.), (7620,40.), (7680,50.)]),
    ('b', {'job':'x'}, [(7440,120.), (7500,240.), (7560,360.), (7620,480.), (7680,600.), (7740,720.), (7800,840.), (7860,960.), (7920,1080.)]),
    ('b', {'job':'y'}, [(7500,60.), (7560,120.), (7860,180.), (7920,240.)]),
    ('c', {'job':'x','zone':'east'}, [(7500,60.), (7560,120.), (7620,180.), (7680,240.)]);

-- Warm one branch independently. The denominator is cold, and job z has no match.
SELECT count() FROM prometheusQueryRange(ts_subexpr, 'rate(a[5m])', 7560, 7680, 60)
SETTINGS log_comment = 'subexpr_01';
SELECT tags, arrayMap(p -> round(p.2, 6), samples)
FROM prometheusQueryRange(ts_subexpr, 'rate(a[5m]) / rate(b[5m])', 7560, 7680, 60)
ORDER BY tags SETTINGS log_comment = 'subexpr_02';

-- Advance just the denominator. The next ratio has a partial hit and a full hit.
SELECT count() FROM prometheusQueryRange(ts_subexpr, 'rate(b[5m])', 7620, 7920, 60)
SETTINGS log_comment = 'subexpr_03';
SELECT tags, arrayMap(p -> (toUInt32(p.1), round(p.2, 6)), samples)
FROM prometheusQueryRange(ts_subexpr, 'rate(a[5m]) / rate(b[5m])', 7620, 7920, 60)
ORDER BY tags SETTINGS log_comment = 'subexpr_04';
-- Compare with the uncached result across a reset and a gap in b.
SELECT tags, arrayMap(p -> (toUInt32(p.1), round(p.2, 6)), samples)
FROM prometheusQueryRange(ts_subexpr, 'rate(a[5m]) / rate(b[5m])', 7620, 7920, 60)
ORDER BY tags SETTINGS use_time_series_rollup_cache = 0, log_comment = 'subexpr_05';

-- The parent operator and the other operand can change independently.
SELECT tags, arrayMap(p -> round(p.2, 6), samples)
FROM prometheusQueryRange(ts_subexpr, '100 * (rate(a[5m]) + rate(b[5m]))', 7560, 7680, 60)
ORDER BY tags SETTINGS log_comment = 'subexpr_06';
SELECT tags, arrayMap(p -> round(p.2, 6), samples)
FROM prometheusQueryRange(ts_subexpr, 'rate(a[5m]) / on(job) group_left(zone) rate(c[5m])', 7560, 7680, 60)
ORDER BY tags SETTINGS log_comment = 'subexpr_07';

-- A repeated subtree is evaluated once. Aggregate rollups have their own cache keys.
SELECT count() FROM prometheusQueryRange(ts_subexpr, 'irate(a[5m]) / irate(a[5m])', 7560, 7680, 60)
SETTINGS log_comment = 'subexpr_08';
SELECT tags, arrayMap(p -> round(p.2, 6), samples)
FROM prometheusQueryRange(ts_subexpr, 'sum by(job)(rate(a[5m])) / sum by(job)(rate(b[5m]))', 7560, 7680, 60)
ORDER BY tags SETTINGS log_comment = 'subexpr_09';
SELECT count() FROM prometheusQueryRange(ts_subexpr, 'sum by(job)(rate(a[5m]))', 7560, 7680, 60)
SETTINGS log_comment = 'subexpr_10';

-- Use the actual inner grid for a subquery. The same expression appears at two resolutions.
SELECT tags, arrayMap(p -> round(p.2, 6), samples)
FROM prometheusQueryRange(ts_subexpr, 'rate(a[5m]) / sum_over_time(rate(a[5m])[2m:30s])', 7560, 7680, 60)
ORDER BY tags SETTINGS log_comment = 'subexpr_11';
SELECT tags, arrayMap(p -> round(p.2, 6), samples)
FROM prometheusQueryRange(ts_subexpr, 'rate(a[5m]) / sum_over_time(rate(a[5m])[2m:30s])', 7560, 7680, 60)
ORDER BY tags SETTINGS use_time_series_rollup_cache = 0;

-- A matcher pushed to the other operand must not reuse an unfiltered grid.
SELECT tags, arrayMap(p -> round(p.2, 6), samples)
FROM prometheusQueryRange(ts_subexpr, 'rate(a[5m]) / rate(b{job="x"}[5m])', 7560, 7680, 60)
ORDER BY tags SETTINGS log_comment = 'subexpr_12';
SELECT count() FROM prometheusQueryRange(ts_subexpr, 'rate(a[5m]) / rate(b[5m])', 7560, 7680, 60)
SETTINGS log_comment = 'subexpr_13';

-- A backfill in the input window invalidates affected blocks even when the parent query changes.
INSERT INTO ts_subexpr (metric_name, tags, samples) VALUES ('a', {'job':'x'}, [(7530, 210.)]);
SELECT tags, arrayMap(p -> round(p.2, 6), samples)
FROM prometheusQueryRange(ts_subexpr, 'rate(a[5m]) / rate(b[5m])', 7560, 7680, 60)
ORDER BY tags SETTINGS log_comment = 'subexpr_14';

ALTER TABLE ts_subexpr MODIFY SETTING rollup_cache_expiration_seconds = 0;
SELECT tags, arrayMap(p -> round(p.2, 6), samples)
FROM prometheusQueryRange(ts_subexpr, 'rate(a[5m]) / rate(b[5m])', 7560, 7680, 60)
ORDER BY tags SETTINGS log_comment = 'subexpr_15';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['TimeSeriesRollupCacheMisses'], ProfileEvents['TimeSeriesRollupCachePartialHits'],
    ProfileEvents['TimeSeriesRollupCacheFullHits'], ProfileEvents['TimeSeriesRollupCacheReadPoints'],
    ProfileEvents['TimeSeriesRollupCacheWrittenPoints']
FROM system.query_log
WHERE event_date >= yesterday() AND type = 'QueryFinish' AND current_database = currentDatabase()
    AND startsWith(log_comment, 'subexpr_')
ORDER BY log_comment
SETTINGS enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
DROP TABLE ts_subexpr;
