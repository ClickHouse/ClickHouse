-- Tags: no-fasttest
-- PromQL requires ANTLR4.

SET enable_time_series_table = 1;
SET enable_time_series_aggregate_functions = 1;
SET use_query_cache = 0;
SET use_time_series_rollup_cache = 1;
SET enable_materialized_cte = 1;
SET max_threads = 4;
SET max_block_size = 1;
SET log_queries = 1;
SET log_queries_probability = 1;
SET log_profile_events = 1;

CREATE TABLE ts_scalar ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0;
INSERT INTO ts_scalar (metric_name, tags, samples) VALUES
    ('cpu', {'job':'a'}, [(126, 1.), (127, 2.), (128, 4.), (129, 8.)]),
    ('cpu', {'job':'b'}, [(126, 2.), (127, 4.), (128, 8.), (129, 16.)]),
    ('old', {'job':'a'}, [(126, 1.), (127, 2.)]),
    ('new', {'job':'a'}, [(128, 3.), (129, 4.)]),
    ('old', {'job':'b'}, [(126, 7.)]),
    ('new', {'job':'c'}, [(129, 8.)]);

-- A cold scalar query must store the unscaled values. A different expression can reuse the block.
SELECT tags['job'], arrayMap(p -> p.2, samples) FROM prometheusQueryRange(ts_scalar, 'avg_over_time(cpu[1s]) * 100', 126, 127, 1)
ORDER BY tags SETTINGS log_comment = 'scalar_01';
SELECT tags['job'], arrayMap(p -> p.2, samples) FROM prometheusQueryRange(ts_scalar, 'avg_over_time(cpu[1s])', 126, 127, 1)
ORDER BY tags SETTINGS log_comment = 'scalar_02';
SELECT tags['job'], arrayMap(p -> p.2, samples) FROM prometheusQueryRange(ts_scalar, '10 - 8 / (avg_over_time(cpu[1s]) * (1 + 1))', 126, 127, 1)
ORDER BY tags SETTINGS log_comment = 'scalar_03';

-- Extend the grid across a block boundary, then reuse two aligned blocks and slice the edges.
SELECT tags['job'], arrayMap(p -> p.2, samples) FROM prometheusQueryRange(ts_scalar, '-(avg_over_time(cpu[1s]) ^ 2) % 7', 126, 129, 1)
ORDER BY tags SETTINGS log_comment = 'scalar_04';
SELECT tags['job'], arrayMap(p -> p.2, samples) FROM prometheusQueryRange(ts_scalar, 'avg_over_time(cpu[1s]) % +Inf', 126, 129, 1)
ORDER BY tags SETTINGS log_comment = 'scalar_05';
SELECT tags['job'], arrayMap(p -> (toUInt32(p.1), p.2), samples)
FROM prometheusQueryRange(ts_scalar, 'avg_over_time(cpu[1s]) + 1', 127, 128, 1)
ORDER BY tags SETTINGS log_comment = 'scalar_06';
SELECT count() FROM prometheusQueryRange(ts_scalar, 'avg_over_time(cpu[1s]) * 0', 126, 129, 1)
SETTINGS log_comment = 'scalar_07';
SELECT arrayMap(p -> p.2, samples) FROM prometheusQueryRange(ts_scalar, 'sum(avg_over_time(cpu[1s]))', 126, 129, 1)
SETTINGS log_comment = 'scalar_08';
SELECT arrayMap(p -> p.2, samples) FROM prometheusQueryRange(ts_scalar, '0 atan2 sum(avg_over_time(cpu[1s]))', 126, 129, 1)
SETTINGS log_comment = 'scalar_09';

-- Dropping the metric name combines disjoint series. Both blocks have two rows, with different labels.
SELECT tags['__name__'], tags['job'], arrayMap(p -> p.2, samples) FROM prometheusQueryRange(ts_scalar, 'last_over_time({__name__=~"old|new"}[1s])', 126, 129, 1)
ORDER BY tags SETTINGS log_comment = 'scalar_10';
SELECT mapContains(tags, '__name__'), tags['job'], arrayMap(p -> p.2, samples)
FROM prometheusQueryRange(ts_scalar, 'last_over_time({__name__=~"old|new"}[1s]) * 2', 126, 129, 1)
ORDER BY tags SETTINGS log_comment = 'scalar_11';
SELECT mapContains(tags, '__name__'), tags['job'], arrayMap(p -> p.2, samples)
FROM prometheusQueryRange(ts_scalar, '-last_over_time({__name__=~"old|new"}[1s])', 126, 129, 1)
ORDER BY tags SETTINGS log_comment = 'scalar_12';
SELECT count() FROM prometheusQueryRange(ts_scalar, 'last_over_time({__name__=~"old|cpu"}[1s]) * 2', 126, 129, 1); -- { serverError CANNOT_EXECUTE_PROMQL_QUERY }

-- Comparisons, nonconstant scalars and vector matching reuse the inner rollup without scalar postprocessing.
SELECT count() FROM prometheusQueryRange(ts_scalar, 'avg_over_time(cpu[1s]) > 1', 126, 129, 1)
SETTINGS log_comment = 'scalar_13';
SELECT count() FROM prometheusQueryRange(ts_scalar, 'avg_over_time(cpu[1s]) + time()', 126, 129, 1)
SETTINGS log_comment = 'scalar_14';
SELECT count() FROM prometheusQueryRange(ts_scalar, 'avg_over_time(cpu[1s]) / avg_over_time(cpu[1s])', 126, 129, 1)
SETTINGS log_comment = 'scalar_15';
SELECT count() FROM prometheusQueryRange(ts_scalar, 'avg_over_time(missing[1s]) + 1', 126, 127, 1)
SETTINGS log_comment = 'scalar_16';
SELECT count() FROM prometheusQueryRange(ts_scalar, 'avg_over_time(missing[1s])', 126, 127, 1)
SETTINGS log_comment = 'scalar_17';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['TimeSeriesRollupCacheScalarQueries'], ProfileEvents['TimeSeriesRollupCacheMisses'],
    ProfileEvents['TimeSeriesRollupCachePartialHits'], ProfileEvents['TimeSeriesRollupCacheFullHits'],
    ProfileEvents['TimeSeriesRollupCacheDirectHits'], ProfileEvents['TimeSeriesRollupCacheAlignedHits'],
    ProfileEvents['TimeSeriesRollupCacheReadPoints']
FROM system.query_log
WHERE event_date >= yesterday() AND type = 'QueryFinish' AND current_database = currentDatabase()
    AND startsWith(log_comment, 'scalar_')
ORDER BY log_comment
SETTINGS max_block_size = 65536, enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
DROP TABLE ts_scalar;
