-- Tags: no-fasttest
-- PromQL requires ANTLR4.

SET enable_time_series_table = 1;
SET enable_time_series_aggregate_functions = 1;
SET use_query_cache = 0;
SET use_time_series_rollup_cache = 1;
SET max_block_size = 1;
SET enable_positional_arguments = 1;
SET log_queries = 1;
SET log_queries_probability = 1;
SET log_profile_events = 1;

CREATE TABLE ts_rollup ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0;
INSERT INTO ts_rollup (metric_name, tags, samples) VALUES
    ('cpu', {'job':'a'}, [(100, 1.), (110, 2.), (120, 3.), (130, 4.)]),
    ('cpu', {'job':'b'}, [(130, 5.)]),
    ('cpu', {'job':'c'}, [(100, 6.)]),
    ('cpu', {'job':'d'}, [(115, 7.)]);

SELECT tags['job'], arrayMap(point -> (toUInt32(point.1), point.2), samples)
FROM prometheusQueryRange(ts_rollup, 'sum_over_time(cpu[10s])', 100, 120, 10)
ORDER BY 1 SETTINGS log_comment = 'rollup_01';

SELECT tags['job'] FROM prometheusQueryRange(ts_rollup, 'sum_over_time(cpu[10s])', 100, 120, 10)
ORDER BY 1 SETTINGS log_comment = 'rollup_02';

SELECT tags['job'], arrayMap(point -> (toUInt32(point.1), point.2), samples)
FROM prometheusQueryRange(ts_rollup, 'sum_over_time(cpu[10s])', 110, 131, 10)
ORDER BY 1 SETTINGS log_comment = 'rollup_03';

SELECT tags['job'], arrayMap(point -> point.2, samples)
FROM prometheusQueryRange(ts_rollup, 'sum_over_time(cpu[10s])', 110, 120, 10)
ORDER BY 1 SETTINGS log_comment = 'rollup_04';

SELECT tags['job'], arrayMap(point -> (toUnixTimestamp64Milli(point.1), point.2), samples)
FROM prometheusQueryRange(ts_rollup, 'sum_over_time(cpu[10s])', 110.5, 130.5, 10)
ORDER BY 1 SETTINGS log_comment = 'rollup_05';

INSERT INTO ts_rollup (metric_name, tags, samples) VALUES ('cpu', {'job':'a'}, [(140, 8.)]);
SELECT arrayMap(point -> point.2, samples)
FROM prometheusQueryRange(ts_rollup, 'sum_over_time(cpu[10s])', 120, 140, 10)
ORDER BY 1 SETTINGS log_comment = 'rollup_06';

INSERT INTO ts_rollup (metric_name, tags, samples) VALUES ('cpu', {'job':'a'}, [(115, 10.)]);
SELECT tags['job'], arrayMap(point -> point.2, samples)
FROM prometheusQueryRange(ts_rollup, 'sum_over_time(cpu[10s])', 120, 140, 10)
ORDER BY 1 SETTINGS log_comment = 'rollup_07';

SELECT arrayMap(point -> point.2, samples)
FROM prometheusQueryRange(ts_rollup, 'sum(max_over_time(cpu[10s]))', 100, 120, 10);
SELECT arrayMap(point -> point.2, samples)
FROM prometheusQueryRange(ts_rollup, 'sum(max_over_time(cpu[10s]))', 110, 130, 10)
SETTINGS log_comment = 'rollup_08';

SELECT count() FROM prometheusQueryRange(ts_rollup, 'sum_over_time(cpu[10s])', 120, 140, 10)
SETTINGS log_comment = 'rollup_09', use_time_series_rollup_cache = 0;
SYSTEM CLEAR TIME SERIES CACHES ts_rollup;
SELECT count() FROM prometheusQueryRange(ts_rollup, 'sum_over_time(cpu[10s])', 120, 140, 10)
SETTINGS log_comment = 'rollup_10';

TRUNCATE TABLE ts_rollup;
SELECT count() FROM prometheusQueryRange(ts_rollup, 'sum_over_time(cpu[10s])', 120, 140, 10)
SETTINGS log_comment = 'rollup_11';
INSERT INTO ts_rollup (metric_name, tags, samples) VALUES ('cpu', {'job':'e'}, [(150, 9.)]);
SELECT tags['job'], arrayMap(point -> point.2, samples)
FROM prometheusQueryRange(ts_rollup, 'sum_over_time(cpu[10s])', 130, 150, 10)
SETTINGS log_comment = 'rollup_12';

SELECT arrayMap(point -> toUInt32(point.1), samples)
FROM prometheusQueryRange(ts_rollup, 'absent_over_time(cpu[10s])', 130, 150, 10);
SELECT arrayMap(point -> toUInt32(point.1), samples)
FROM prometheusQueryRange(ts_rollup, 'absent_over_time(cpu[10s])', 140, 160, 10)
SETTINGS log_comment = 'rollup_13';
SELECT arrayMap(point -> point.2, samples)
FROM prometheusQueryRange(ts_rollup, 'stdvar_over_time(cpu[20s])', 140, 160, 10)
SETTINGS log_comment = 'rollup_14';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['TimeSeriesRollupCacheMisses'], ProfileEvents['TimeSeriesRollupCacheFullHits'],
    ProfileEvents['TimeSeriesRollupCachePartialHits'], ProfileEvents['TimeSeriesRollupCacheReadPoints']
FROM system.query_log
WHERE event_date >= yesterday() AND type = 'QueryFinish' AND current_database = currentDatabase()
    AND startsWith(log_comment, 'rollup_')
ORDER BY log_comment
SETTINGS max_block_size = 65536, enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
DROP TABLE ts_rollup;
