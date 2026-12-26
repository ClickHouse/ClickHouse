-- Tags: no-fasttest
-- PromQL requires ANTLR4.

SET enable_time_series_table = 1;
SET enable_time_series_aggregate_functions = 1;
SET use_query_cache = 0;
SET use_time_series_rollup_cache = 1;
SET log_queries = 1;
SET log_queries_probability = 1;
SET log_profile_events = 1;

CREATE TABLE ts_restore ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0;
INSERT INTO ts_restore (metric_name, tags, samples) VALUES ('m', {'job':'x'}, [(100,5.), (110,6.)]);
BACKUP TABLE ts_restore TO Memory('ts_restore') FORMAT Null;
TRUNCATE TABLE ts_restore;

-- An empty result is a valid cached interval.
SELECT count() FROM prometheusQueryRange(ts_restore, 'sum_over_time(m[10s])', 100, 110, 10);
SELECT count() FROM prometheusQueryRange(ts_restore, 'sum_over_time(m[10s])', 100, 110, 10)
SETTINGS log_comment = 'restore_rollup_1';

RESTORE TABLE ts_restore FROM Memory('ts_restore') FORMAT Null;
SELECT arrayMap(p -> p.2, samples) FROM prometheusQueryRange(ts_restore, 'sum_over_time(m[10s])', 100, 110, 10)
SETTINGS log_comment = 'restore_rollup_2';
SELECT arrayMap(p -> p.2, samples) FROM prometheusQueryRange(ts_restore, 'sum_over_time(m[10s])', 100, 110, 10)
SETTINGS log_comment = 'restore_rollup_3';

-- A failed restore must release the guard too.
RESTORE TABLE ts_restore FROM Memory('ts_restore') FORMAT Null; -- { serverError CANNOT_RESTORE_TABLE }
SELECT arrayMap(p -> p.2, samples) FROM prometheusQueryRange(ts_restore, 'sum_over_time(m[10s])', 100, 110, 10);
SELECT arrayMap(p -> p.2, samples) FROM prometheusQueryRange(ts_restore, 'sum_over_time(m[10s])', 100, 110, 10)
SETTINGS log_comment = 'restore_rollup_4';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['TimeSeriesRollupCacheMisses'], ProfileEvents['TimeSeriesRollupCacheFullHits']
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND event_date >= yesterday()
    AND startsWith(log_comment, 'restore_rollup_')
ORDER BY log_comment
SETTINGS enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

DROP TABLE ts_restore;
