-- Tags: no-fasttest
-- PromQL requires ANTLR4.

SET enable_time_series_table = 1;
SET enable_time_series_aggregate_functions = 1;
SET use_query_cache = 0;
SET use_time_series_rollup_cache = 1;
SET max_threads = 4;
SET max_block_size = 128;
SET merge_tree_min_rows_for_concurrent_read = 1;
SET merge_tree_min_bytes_for_concurrent_read = 1;

CREATE TABLE ts_streams ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0;

-- Interleave old-only, new-only and shared labels across many chunks and a block boundary.
INSERT INTO ts_streams (metric_name, tags, samples)
SELECT 'cpu', map('id', toString(number)),
    arrayMap(t -> (toDateTime64(t, 3), toFloat64(number * 10 + t)),
        multiIf(number % 3 = 0, [126, 127], number % 3 = 1, [128, 129], [126, 127, 128, 129]))
FROM numbers(16384);

SELECT count(), sum(length(samples))
FROM prometheusQueryRange(ts_streams, 'sum_over_time(cpu[1s])', 126, 127, 1);

-- The fresh streams must be globally ordered before the cached rows can be merged.
WITH toUInt64(tags['id']) AS id,
    multiIf(id % 3 = 0, [126, 127], id % 3 = 1, [128, 129], [126, 127, 128, 129]) AS times
SELECT count(), uniqExact(id), countIf(arrayMap(p -> (toUInt32(p.1), p.2), samples)
    != arrayMap(t -> (toUInt32(t), toFloat64(2 * (id * 10 + t))), times))
FROM prometheusQueryRange(ts_streams, 'sum_over_time(cpu[1s]) * 2', 126, 129, 1);

-- Read both cached blocks. Check every row again with the original, unscaled values.
WITH toUInt64(tags['id']) AS id,
    multiIf(id % 3 = 0, [126, 127], id % 3 = 1, [128, 129], [126, 127, 128, 129]) AS times
SELECT count(), uniqExact(id), countIf(arrayMap(p -> (toUInt32(p.1), p.2), samples)
    != arrayMap(t -> (toUInt32(t), toFloat64(id * 10 + t)), times))
FROM prometheusQueryRange(ts_streams, 'sum_over_time(cpu[1s])', 126, 129, 1);

DROP TABLE ts_streams;
