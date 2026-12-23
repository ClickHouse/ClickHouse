-- Tags: no-fasttest
-- PromQL requires ANTLR4.

SET enable_time_series_table = 1;
SET enable_time_series_aggregate_functions = 1;
SET use_query_cache = 0;
SET use_time_series_rollup_cache = 1;
SET enable_parallel_replicas = 0;
SET automatic_parallel_replicas_mode = 0;
SET log_queries = 1;
SET log_queries_probability = 1;
SET log_profile_events = 1;

CREATE TABLE ts_expiration ENGINE = TimeSeries
SETTINGS recent_samples_ttl_seconds = 0, rollup_cache_expiration_seconds = 0;
INSERT INTO ts_expiration (metric_name, tags, samples) VALUES ('cpu', {'job':'a'}, [(100, 2.), (110, 3.)]);

-- An older schema cannot store the expiration setting inherited from the source table.
CREATE TABLE ts_copy AS ts_expiration SETTINGS version = 16;
ALTER TABLE ts_copy MODIFY SETTING rollup_cache_expiration_seconds = 60; -- { serverError INVALID_SETTING_VALUE }
DROP TABLE ts_copy;

SELECT arrayMap(p -> p.2, samples) FROM prometheusQueryRange(ts_expiration, 'sum_over_time(cpu[10s])', 100, 110, 10)
SETTINGS log_comment = 'rollup_expiration_1';

ALTER TABLE ts_expiration MODIFY SETTING rollup_cache_expiration_seconds = 7200;
SELECT arrayMap(p -> p.2, samples) FROM prometheusQueryRange(ts_expiration, 'sum_over_time(cpu[10s])', 100, 110, 10)
SETTINGS log_comment = 'rollup_expiration_2';
SELECT arrayMap(p -> p.2, samples) FROM prometheusQueryRange(ts_expiration, 'sum_over_time(cpu[10s])', 100, 110, 10)
SETTINGS log_comment = 'rollup_expiration_3';

-- Resetting the lifetime clears blocks written with the longer lifetime.
ALTER TABLE ts_expiration RESET SETTING rollup_cache_expiration_seconds;
SELECT arrayMap(p -> p.2, samples) FROM prometheusQueryRange(ts_expiration, 'sum_over_time(cpu[10s])', 100, 110, 10)
SETTINGS log_comment = 'rollup_expiration_4';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['TimeSeriesRollupCacheMisses'], ProfileEvents['TimeSeriesRollupCacheFullHits'],
    ProfileEvents['TimeSeriesRollupCacheWrites']
FROM system.query_log
WHERE event_date >= yesterday() AND type = 'QueryFinish' AND current_database = currentDatabase()
    AND startsWith(log_comment, 'rollup_expiration_')
ORDER BY log_comment;

DROP TABLE ts_expiration;
