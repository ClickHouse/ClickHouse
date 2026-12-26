-- Tags: no-fasttest
-- PromQL requires ANTLR4.

SET enable_time_series_table = 1;
SET enable_time_series_aggregate_functions = 1;
SET use_query_cache = 0;
SET use_time_series_rollup_cache = 1;
SET log_queries = 1;
SET log_queries_probability = 1;
SET log_profile_events = 1;

CREATE TABLE ts_functions ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0;
INSERT INTO ts_functions (metric_name, tags, samples) VALUES
    ('cpu', {'job':'a'}, [(95, 2.), (100, 4.), (105, 6.), (110, 10.), (115, 12.), (120, 18.)]);

-- At the window boundary, disjoint windows can reuse the result of a shorter query.
SELECT arrayMap(p -> p.2, samples)
FROM prometheusQueryRange(ts_functions, 'stddev_over_time(cpu[10s])', 100, 110, 10);
SELECT arrayMap(p -> p.2, samples)
FROM prometheusQueryRange(ts_functions, 'stddev_over_time(cpu[10s])', 100, 120, 10)
SETTINGS log_comment = 'rc_function_disjoint';

-- Extending the window by one second introduces overlap. Evaluate the whole range in one pass.
SELECT length(samples)
FROM prometheusQueryRange(ts_functions, 'stddev_over_time(cpu[11s])', 100, 120, 10)
SETTINGS log_comment = 'rc_function_overlap';

-- The cached aggregation must retain the metric name requested by `by (__name__)`.
SELECT tags, arrayMap(p -> p.2, samples)
FROM prometheusQueryRange(ts_functions, 'sum by (__name__) (first_over_time(cpu[10s]))', 100, 120, 10);
SELECT tags, arrayMap(p -> p.2, samples)
FROM prometheusQueryRange(ts_functions, 'sum by (__name__) (first_over_time(cpu[10s]))', 100, 120, 10)
SETTINGS log_comment = 'rc_function_name';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['TimeSeriesRollupCacheMisses'], ProfileEvents['TimeSeriesRollupCacheFullHits'],
    ProfileEvents['TimeSeriesRollupCachePartialHits']
FROM system.query_log
WHERE event_date >= yesterday() AND type = 'QueryFinish' AND current_database = currentDatabase()
    AND startsWith(log_comment, 'rc_function_')
ORDER BY log_comment
SETTINGS max_block_size = 65536, enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

DROP TABLE ts_functions;
