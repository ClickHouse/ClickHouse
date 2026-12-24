-- Tags: no-fasttest
-- PromQL requires ANTLR4.

SET enable_time_series_table = 1;
SET enable_time_series_aggregate_functions = 1;
SET use_query_cache = 0;
SET use_time_series_rollup_cache = 1;
SET max_block_size = 1;
SET log_queries = 1;
SET log_queries_probability = 1;
SET log_profile_events = 1;

CREATE TABLE ts_append ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0;
INSERT INTO ts_append (metric_name, tags, samples)
SELECT 'm', map('job', 'b'), arrayMap(i -> (i, toFloat64(i)), range(20, 131));
INSERT INTO ts_append (metric_name, tags, samples) VALUES
    ('m', {'job':'a'}, [(39, 1.), (96, 2.)]),
    ('m', {'job':'c'}, [(80, 3.), (82, 4.), (97, 5.)]);

-- Seal the initial prefix. The next refresh rewrites only the two-step tail.
SELECT count() FROM prometheusQueryRange(ts_append, 'sum_over_time(m[1s])', 32, 79, 1)
SETTINGS log_comment = 'append_01';
SELECT count() FROM prometheusQueryRange(ts_append, 'sum_over_time(m[1s])', 33, 80, 1)
SETTINGS log_comment = 'append_02';
SELECT count() FROM prometheusQueryRange(ts_append, 'sum_over_time(m[1s])', 34, 81, 1)
SETTINGS log_comment = 'append_03';

-- Fill the tail and cross a segment boundary. Labels can vanish and reappear.
SELECT count() FROM prometheusQueryRange(ts_append, 'sum_over_time(m[1s])', 48, 95, 1)
SETTINGS log_comment = 'append_04';
SELECT count() FROM prometheusQueryRange(ts_append, 'sum_over_time(m[1s])', 49, 96, 1)
SETTINGS log_comment = 'append_05';
SELECT tags['job'], arrayMap(p -> (toUInt32(p.1), p.2), samples)
FROM prometheusQueryRange(ts_append, 'sum_over_time(m[1s])', 95, 97, 1)
ORDER BY tags SETTINGS log_comment = 'append_06';
SELECT tags['job'], length(samples), toUInt32(samples[1].1), toUInt32(samples[-1].1), arraySum(p -> p.2, samples)
FROM prometheusQueryRange(ts_append, 'sum_over_time(m[1s])', 32, 97, 1)
ORDER BY tags SETTINGS log_comment = 'append_07';

-- Extending the left edge must preserve all segments outside the requested slice.
SELECT count() FROM prometheusQueryRange(ts_append, 'sum_over_time(m[1s])', 28, 35, 1);
SELECT tags['job'], length(samples), toUInt32(samples[1].1), toUInt32(samples[-1].1), arraySum(p -> p.2, samples)
FROM prometheusQueryRange(ts_append, 'sum_over_time(m[1s])', 28, 97, 1)
ORDER BY tags SETTINGS log_comment = 'append_08';

-- A backfill also invalidates entries built by extending a shared prefix.
SELECT count() FROM prometheusQueryRange(ts_append, 'sum_over_time(m[1s])', 30, 98, 1);
INSERT INTO ts_append (metric_name, tags, samples) VALUES ('m', {'job':'a'}, [(40, 11.)]);
SELECT arrayMap(p -> (toUInt32(p.1), p.2), samples)
FROM prometheusQueryRange(ts_append, 'sum_over_time(m[1s])', 32, 98, 1)
WHERE tags['job'] = 'a' SETTINGS log_comment = 'append_09';

-- Seal a full block once, including covered positions without samples. Then
-- reuse it across the block boundary with identical labels in the new block.
SELECT count() FROM prometheusQueryRange(ts_append, 'max_over_time(m{job="b"}[1s])', 0, 95, 1);
SELECT count() FROM prometheusQueryRange(ts_append, 'max_over_time(m{job="b"}[1s])', 0, 111, 1)
SETTINGS log_comment = 'append_10';
SELECT length(samples) FROM prometheusQueryRange(ts_append, 'max_over_time(m{job="b"}[1s])', 0, 127, 1)
SETTINGS log_comment = 'append_10a';
SELECT length(samples) FROM prometheusQueryRange(ts_append, 'max_over_time(m{job="b"}[1s])', 0, 127, 1)
SETTINGS log_comment = 'append_10b';
SELECT arrayMap(p -> toUInt32(p.1), samples) = range(20, 129), arraySum(p -> p.2, samples)
FROM prometheusQueryRange(ts_append, 'max_over_time(m{job="b"}[1s])', 0, 128, 1)
SETTINGS log_comment = 'append_11';
SELECT arrayMap(p -> toUInt32(p.1), samples) = range(20, 129), arraySum(p -> p.2, samples)
FROM prometheusQueryRange(ts_append, 'max_over_time(m{job="b"}[1s])', 0, 128, 1)
SETTINGS log_comment = 'append_12';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['TimeSeriesRollupCacheMisses'], ProfileEvents['TimeSeriesRollupCachePartialHits'],
    ProfileEvents['TimeSeriesRollupCacheFullHits'], ProfileEvents['TimeSeriesRollupCacheWrittenBlocks'],
    ProfileEvents['TimeSeriesRollupCacheWrittenPoints'], ProfileEvents['TimeSeriesRollupCacheDirectHits']
FROM system.query_log
WHERE event_date >= yesterday() AND type = 'QueryFinish' AND current_database = currentDatabase()
    AND startsWith(log_comment, 'append_')
ORDER BY log_comment
SETTINGS max_block_size = 65536, enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
DROP TABLE ts_append;
