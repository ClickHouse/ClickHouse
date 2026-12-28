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

CREATE TABLE ts_encoding ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0;
INSERT INTO ts_encoding (metric_name, tags, samples)
SELECT 'm', map('id', toString(number)),
       arrayMap(i -> (64.125 + i * 0.5, toFloat64(i + 1)),
           arrayFilter(i -> number IN (0, 2) OR (number = 1 AND i IN (0, 1, 63, 64, 126, 127))
               OR (number = 3 AND i < 16) OR (number = 4 AND i = 127), range(128)))
FROM numbers(5);

INSERT INTO ts_encoding (metric_name, tags, samples) VALUES
    ('special', {'id':'0'}, [(64.125, nan), (64.625, 0.), (65.125, inf), (65.625, -inf)]),
    ('special', {'id':'1'}, [(64.125, nan), (65.125, inf)]);

-- A complete block with interleaved dense and sparse rows. Test the last slot,
-- both sides of the midpoint and a non-zero phase on a fractional grid.
SELECT sum(length(samples)) FROM prometheusQueryRange(ts_encoding, 'max_over_time(m[500ms])', 64.125, 127.625, 0.5)
SETTINGS log_comment = 'encoding_mixed';

SELECT tags['id'], length(samples), arraySum(x -> x.2, samples),
       arrayAll(x -> toFloat64(x.1) = 64.125 + (x.2 - 1) * 0.5, samples)
FROM prometheusQueryRange(ts_encoding, 'max_over_time(m[500ms])', 64.125, 127.625, 0.5)
ORDER BY tags SETTINGS log_comment = 'encoding_exact';

SELECT tags['id'], _rollup_grid FROM prometheusQueryRange(ts_encoding, 'max_over_time(m[500ms])', 94.625, 97.125, 0.5)
ORDER BY tags SETTINGS log_comment = 'encoding_slice';

-- Row 3 is dense in the sealed prefix, then disappears. Completing the block
-- must re-encode it as sparse and keep the new label from the last slot.
SELECT sum(length(samples)) FROM prometheusQueryRange(ts_encoding, 'min_over_time(m[500ms])', 64.125, 71.625, 0.5)
SETTINGS log_comment = 'encoding_prefix';
SELECT sum(length(samples)) FROM prometheusQueryRange(ts_encoding, 'min_over_time(m[500ms])', 66.125, 80.125, 0.5)
SETTINGS log_comment = 'encoding_tail';
SELECT sum(length(samples)) FROM prometheusQueryRange(ts_encoding, 'min_over_time(m[500ms])', 70.125, 127.625, 0.5)
SETTINGS log_comment = 'encoding_compact';

SELECT tags['id'], length(_rollup_grid), arrayCount(x -> isNull(x), _rollup_grid), _rollup_grid[1], _rollup_grid[-1]
FROM prometheusQueryRange(ts_encoding, 'min_over_time(m[500ms])', 64.125, 127.625, 0.5)
ORDER BY tags SETTINGS log_comment = 'encoding_grid';

-- A real NaN occupies a slot. Only absent positions should become NULL.
SELECT sum(length(samples)) FROM prometheusQueryRange(ts_encoding, 'last_over_time(special[500ms])', 64.125, 65.625, 0.5);
SELECT tags['id'], arrayMap(x -> multiIf(isNull(x), 'gap', isNaN(x), 'nan', isInfinite(x), 'inf', 'finite'), _rollup_grid)
FROM prometheusQueryRange(ts_encoding, 'last_over_time(special[500ms])', 64.125, 65.625, 0.5)
ORDER BY tags SETTINGS log_comment = 'encoding_special';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['TimeSeriesRollupCacheDensePoints'], ProfileEvents['TimeSeriesRollupCacheSparsePoints'],
       ProfileEvents['TimeSeriesRollupCacheWrittenPoints'], ProfileEvents['TimeSeriesRollupCacheReadPoints']
FROM system.query_log
WHERE event_date >= yesterday() AND type = 'QueryFinish' AND current_database = currentDatabase()
    AND startsWith(log_comment, 'encoding_')
ORDER BY log_comment
SETTINGS enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

DROP TABLE ts_encoding;
