-- Tags: no-fasttest
-- PromQL requires ANTLR4.

SET enable_time_series_table = 1;
SET enable_time_series_aggregate_functions = 1;
SET use_query_cache = 0;
SET use_time_series_rollup_cache = 1;
SET log_queries = 1;
SET log_queries_probability = 1;
SET log_profile_events = 1;

CREATE TABLE ts_insert_range ENGINE = TimeSeries
SETTINGS samples_bucket_step_seconds = 60, recent_samples_bucket_step_seconds = 15, recent_samples_ttl_seconds = 3600;

-- Warm four consecutive cache blocks with one sample each.
INSERT INTO ts_insert_range (metric_name, tags, samples) VALUES
    ('m', {'job':'a'}, [(10.25, 1.), (130.25, 2.), (260.25, 4.), (390.25, 8.)]);
SELECT sum(length(samples)) FROM prometheusQueryRange(ts_insert_range, 'sum_over_time(m[1s])', 1.25, 400.25, 1);

-- The first series only appends. An earlier sample in another series invalidates all four cache blocks.
INSERT INTO ts_insert_range (metric_name, tags, samples) VALUES
    ('m', {'job':'b'}, [(466.25, 16.), (461.25, 32.)]),
    ('m', {'job':'c'}, [(199.25, 64.), (132.25, 128.)]);
SELECT tags['job'], arrayMap(p -> p.2, samples)
FROM prometheusQueryRange(ts_insert_range, 'sum_over_time(m[1s])', 1.25, 400.25, 1)
ORDER BY tags SETTINGS log_comment = 'ts_insert_range_backfill';

SYSTEM FLUSH LOGS query_log;
SELECT ProfileEvents['TimeSeriesRollupCacheMisses'], ProfileEvents['TimeSeriesRollupCacheReadBlocks'],
    ProfileEvents['TimeSeriesRollupCacheWrittenBlocks']
FROM system.query_log
WHERE event_date >= yesterday() AND type = 'QueryFinish' AND current_database = currentDatabase()
    AND log_comment = 'ts_insert_range_backfill'
SETTINGS max_block_size = 65536, enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

DROP TABLE ts_insert_range;
