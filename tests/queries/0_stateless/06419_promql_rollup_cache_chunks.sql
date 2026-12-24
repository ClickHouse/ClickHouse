-- Tags: no-fasttest
-- PromQL requires ANTLR4.

SET enable_time_series_table = 1;
SET enable_time_series_aggregate_functions = 1;
SET use_query_cache = 0;
SET use_time_series_rollup_cache = 1;
SET log_queries = 1;
SET log_queries_probability = 1;
SET log_profile_events = 1;

CREATE TABLE ts_chunks ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0;
INSERT INTO ts_chunks (metric_name, tags, samples)
SELECT 'm', map('id', toString(number)), [(1024 + number, toFloat64(number))] FROM numbers(41);

-- Full hits must resume at the correct sparse slot and label, including the short final batch.
SELECT sum(length(samples)) FROM prometheusQueryRange(ts_chunks, 'max_over_time(m[1s])', 1024, 1151, 1);
SELECT max(blockSize()) <= 4, count(), uniqExact(tags['id']),
    countIf(_rollup_grid[toUInt64(tags['id']) + 1] = toFloat64(tags['id'])), sum(arrayCount(isNotNull, _rollup_grid))
FROM prometheusQueryRange(ts_chunks, 'max_over_time(m[1s])', 1024, 1151, 1)
SETTINGS max_block_size = 4, preferred_block_size_bytes = 0, log_comment = 'ts_chunks_direct';

-- The byte target applies to the expanded grid, even for a single stored value per series.
SELECT max(blockSize()) <= 2, count(), sum(length(_rollup_grid))
FROM prometheusQueryRange(ts_chunks, 'max_over_time(m[1s])', 1024, 1151, 1)
SETTINGS max_block_size = 100, preferred_block_size_bytes = 2304;

-- Trimming drops entire rows. A run of absent labels must not terminate the source.
SELECT max(blockSize()) <= 3, count(), sum(length(samples)), sum(samples[1].2)
FROM prometheusQueryRange(ts_chunks, 'max_over_time(m[1s])', 1034, 1054, 1)
SETTINGS max_block_size = 3;

-- The next block contains different labels, so the cached rows must be merged in tag order.
INSERT INTO ts_chunks (metric_name, tags, samples)
SELECT 'm', map('id', toString(number + 20)), [(1152 + number, toFloat64(number))] FROM numbers(31);
SELECT sum(length(samples)) FROM prometheusQueryRange(ts_chunks, 'max_over_time(m[1s])', 1024, 1279, 1);
SELECT max(blockSize()) <= 5, count(), uniqExact(tags['id']), sum(length(samples)), sum(arraySum(p -> p.2, samples))
FROM prometheusQueryRange(ts_chunks, 'max_over_time(m[1s])', 1024, 1279, 1)
SETTINGS max_block_size = 5;

-- One lookup, even when the source returns many chunks.
SYSTEM FLUSH LOGS query_log;
SELECT ProfileEvents['TimeSeriesRollupCacheDirectHits'], ProfileEvents['TimeSeriesRollupCacheReadPoints'],
    ProfileEvents['TimeSeriesRollupCacheGridPoints']
FROM system.query_log
WHERE event_date >= yesterday() AND type = 'QueryFinish' AND current_database = currentDatabase()
    AND log_comment = 'ts_chunks_direct'
SETTINGS max_block_size = 65536, enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

DROP TABLE ts_chunks;
