-- Tags: no-fasttest
-- PromQL requires ANTLR4.
SET enable_time_series_table = 1;
SET enable_time_series_aggregate_functions = 1;
SET use_query_cache = 0;
SET use_time_series_rollup_cache = 1;
SET time_series_rollup_cache_read_ahead_steps = 0;
SET max_block_size = 2;
SET log_queries = 1;
SET log_queries_probability = 1;
SET log_profile_events = 1;

CREATE TABLE ts_grid ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0;
INSERT INTO ts_grid (metric_name, tags, samples)
SELECT if(number < 3, 'a', 'b'), map('job', toString(number % 3)),
       arrayMap(i -> (toFloat64(i) / 2 + 0.125, if(number < 3, 1., 2.) * toFloat64(i)),
           arrayFilter(i -> number % 3 = 0 OR (number % 3 = 1 AND i % 8 < 4) OR (number % 3 = 2 AND i >= 260), range(110, 300)))
FROM numbers(6);

-- A fractional grid with two block boundaries, interior holes and a label appearing in the new tail.
-- Standalone results and the nested grid share cache entries in both directions.
SELECT count(), sum(length(samples)) FROM prometheusQueryRange(ts_grid, 'rate(a[1s])', 61.125, 129.625, 0.5);
SELECT count(), sum(length(samples)) FROM prometheusQueryRange(ts_grid, 'rate(b[1s])', 61.125, 129.625, 0.5);

SELECT tags['job'], length(samples), arraySum(x -> x.2, samples), toFloat64(samples[1].1), toFloat64(samples[-1].1)
FROM prometheusQueryRange(ts_grid, 'rate(a[1s]) / rate(b[1s])', 62.125, 135.125, 0.5)
ORDER BY tags SETTINGS log_comment = 'restore_grid_partial';

SELECT tags['job'], length(samples), arraySum(x -> x.2, samples), toFloat64(samples[1].1), toFloat64(samples[-1].1)
FROM prometheusQueryRange(ts_grid, 'rate(a[1s]) / rate(b[1s])', 62.125, 135.125, 0.5)
ORDER BY tags SETTINGS log_comment = 'restore_grid_full';

SELECT tags['job'], length(samples), arraySum(x -> x.2, samples), toFloat64(samples[1].1), toFloat64(samples[-1].1)
FROM prometheusQueryRange(ts_grid, 'rate(a[1s]) / rate(b[1s])', 62.125, 135.125, 0.5)
ORDER BY tags SETTINGS use_time_series_rollup_cache = 0;

SELECT count(), sum(length(samples)) FROM prometheusQueryRange(ts_grid, 'rate(a[1s])', 62.125, 135.125, 0.5)
SETTINGS log_comment = 'restore_grid_samples';

-- Missing steps must stay NULL. Also check a mixed projection and the uncached path.
SELECT tags['job'], _rollup_grid FROM prometheusQueryRange(ts_grid, 'rate(a[1s])', 127.125, 131.125, 0.5) ORDER BY tags;
SELECT tags['job'], _rollup_grid, length(samples) FROM prometheusQueryRange(ts_grid, 'rate(a[1s])', 127.125, 131.125, 0.5) ORDER BY tags;
SELECT tags['job'], _rollup_grid FROM prometheusQueryRange(ts_grid, 'rate(a[1s])', 127.125, 131.125, 0.5)
ORDER BY tags SETTINGS use_time_series_rollup_cache = 0;

-- Exact hits with identical labels in every block. The dense and sparse rows
-- share one nullable column, with leading, interior and trailing holes.
SELECT sum(length(samples)) FROM prometheusQueryRange(ts_grid, 'max_over_time(a[500ms])', 60.125, 127.625, 0.5);
SELECT tags['job'], length(_rollup_grid), arrayCount(x -> isNull(x), _rollup_grid), arraySum(x -> ifNull(x, 0.), _rollup_grid)
FROM prometheusQueryRange(ts_grid, 'max_over_time(a[500ms])', 60.125, 127.625, 0.5)
ORDER BY tags SETTINGS log_comment = 'restore_grid_aligned';

-- The dense single-block case can share both the offsets and the value column.
SELECT sum(length(samples)) FROM prometheusQueryRange(ts_grid, 'min_over_time(a{job="0"}[500ms])', 64.125, 127.625, 0.5);
SELECT length(_rollup_grid), arrayCount(x -> isNull(x), _rollup_grid), arraySum(x -> ifNull(x, 0.), _rollup_grid)
FROM prometheusQueryRange(ts_grid, 'min_over_time(a{job="0"}[500ms])', 64.125, 127.625, 0.5)
SETTINGS log_comment = 'restore_grid_direct';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['TimeSeriesRollupCacheFullHits'], ProfileEvents['TimeSeriesRollupCachePartialHits'],
       ProfileEvents['TimeSeriesRollupCacheReadPoints'], ProfileEvents['TimeSeriesRollupCacheGridPoints']
FROM system.query_log
WHERE event_date >= yesterday() AND type = 'QueryFinish' AND current_database = currentDatabase()
    AND startsWith(log_comment, 'restore_grid_')
ORDER BY log_comment
SETTINGS enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

DROP TABLE ts_grid;
