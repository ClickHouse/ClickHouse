-- Tags: no-fasttest
-- PromQL requires ANTLR4.

SET enable_time_series_table = 1;
SET enable_time_series_aggregate_functions = 1;
SET use_query_cache = 0;
SET log_queries = 1;
SET log_queries_probability = 1;

CREATE TABLE ts_projection ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0;
INSERT INTO ts_projection (metric_name, tags, samples) VALUES
    ('m', {'job':'a'}, [(100, 0.), (101, 4.), (103, 8.)]),
    ('m', {'job':'b'}, [(102, 5.)]),
    ('m', {'job':'c'}, [(101, nan)]);

-- A grid-only read bypassing the cache keeps zeroes and NaNs, but drops all-NULL series.
SELECT tags['job'], _rollup_grid
FROM prometheusQueryRange(ts_projection, 'max_over_time(m[1s])', 100, 103, 1)
ORDER BY tags SETTINGS use_time_series_rollup_cache = 0, log_comment = 'grid_projection_only';
SELECT tags['job'], _rollup_grid
FROM prometheusQueryRange(ts_projection, 'rate(m[2s])', 100, 103, 1)
ORDER BY tags SETTINGS use_time_series_rollup_cache = 0;

-- A mixed projection uses the same values for the grid and the non-NULL samples.
SELECT _rollup_grid, arrayMap(p -> p.2, samples), tags['job'], histograms
FROM prometheusQueryRange(ts_projection, 'max_over_time(m[1s])', 100, 103, 1)
ORDER BY tags SETTINGS use_time_series_rollup_cache = 1, log_comment = 'grid_projection_mixed';

-- The grid is typed even if no series survives the filter.
SELECT count(), toTypeName(any(_rollup_grid))
FROM prometheusQueryRange(ts_projection, 'rate(m{job="b"}[2s])', 100, 103, 1)
SETTINGS use_time_series_rollup_cache = 0;

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, has(used_functions, 'timeSeriesFromGrid'), has(used_functions, 'arrayReduce')
FROM system.query_log
WHERE event_date >= yesterday() AND type = 'QueryFinish' AND current_database = currentDatabase()
    AND startsWith(log_comment, 'grid_projection_')
ORDER BY log_comment
SETTINGS max_block_size = 65536, enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

DROP TABLE ts_projection;
