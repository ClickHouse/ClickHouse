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

CREATE TABLE ts_blocks ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0;
INSERT INTO ts_blocks (metric_name, tags, samples) VALUES
    ('cpu', {'job':'a'}, [(123, 1.), (127, 2.), (130, 4.), (258, 8.)]),
    ('cpu', {'job':'b'}, [(128, 16.)]),
    ('cpu', {'job':'c'}, [(105, 7.), (124, 32.)]),
    ('cpu', {'job':'d'}, [(250, 64.)]);

-- Cross a block boundary, zoom out on both sides, then pan left and right.
SELECT tags['job'], arrayMap(p -> (toUInt32(p.1), p.2), samples)
FROM prometheusQueryRange(ts_blocks, 'sum_over_time(cpu[3s])', 126, 129, 1)
ORDER BY 1 SETTINGS log_comment = 'blocks_01';
SELECT tags['job'], arrayMap(p -> (toUInt32(p.1), p.2), samples)
FROM prometheusQueryRange(ts_blocks, 'sum_over_time(cpu[3s])', 125, 130, 1)
ORDER BY 1 SETTINGS log_comment = 'blocks_02';
SELECT tags['job'], arrayMap(p -> (toUInt32(p.1), p.2), samples)
FROM prometheusQueryRange(ts_blocks, 'sum_over_time(cpu[3s])', 120, 125, 1)
ORDER BY 1 SETTINGS log_comment = 'blocks_03';
SELECT tags['job'], arrayMap(p -> (toUInt32(p.1), p.2), samples)
FROM prometheusQueryRange(ts_blocks, 'sum_over_time(cpu[3s])', 130, 260, 1)
ORDER BY 1 SETTINGS log_comment = 'blocks_04';
SELECT tags['job'], arrayMap(p -> (toUInt32(p.1), p.2), samples)
FROM prometheusQueryRange(ts_blocks, 'sum_over_time(cpu[3s])', 120, 260, 1)
ORDER BY 1 SETTINGS log_comment = 'blocks_05';

-- A backfill invalidates all three cache blocks for this table, including the one outside the lookback.
INSERT INTO ts_blocks (metric_name, tags, samples) VALUES ('cpu', {'job':'a'}, [(126, 100.)]);
SELECT tags['job'], arrayMap(p -> (toUInt32(p.1), p.2), samples)
FROM prometheusQueryRange(ts_blocks, 'sum_over_time(cpu[3s])', 120, 260, 1)
ORDER BY 1 SETTINGS log_comment = 'blocks_06';

-- Empty coverage on either side of a hole must not hide samples inside the hole.
SELECT count() FROM prometheusQueryRange(ts_blocks, 'sum(max_over_time(cpu[1s]))', 100, 101, 1)
SETTINGS log_comment = 'blocks_07';
SELECT count() FROM prometheusQueryRange(ts_blocks, 'sum(max_over_time(cpu[1s]))', 110, 111, 1)
SETTINGS log_comment = 'blocks_08';
SELECT arrayMap(p -> (toUInt32(p.1), p.2), samples)
FROM prometheusQueryRange(ts_blocks, 'sum(max_over_time(cpu[1s]))', 100, 111, 1)
SETTINGS log_comment = 'blocks_08a';
-- Expanding both ends with little coverage uses one scan, without counting the middle twice.
SELECT arrayMap(p -> (toUInt32(p.1), p.2), samples)
FROM prometheusQueryRange(ts_blocks, 'sum(max_over_time(cpu[1s]))', 99, 132, 1)
SETTINGS log_comment = 'blocks_09';
SELECT count() FROM prometheusQueryRange(ts_blocks, 'sum(max_over_time(cpu[1s]))', 100, 111, 1)
SETTINGS log_comment = 'blocks_10';
SELECT count() FROM prometheusQueryRange(ts_blocks, 'sum(max_over_time(cpu[1s]))', 100, 110, 2)
SETTINGS log_comment = 'blocks_11';
SELECT count() FROM prometheusQueryRange(ts_blocks, 'sum(max_over_time(cpu[1s]))', 101, 111, 2)
SETTINGS log_comment = 'blocks_12';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['TimeSeriesRollupCacheMisses'], ProfileEvents['TimeSeriesRollupCacheFullHits'],
    ProfileEvents['TimeSeriesRollupCachePartialHits'], ProfileEvents['TimeSeriesRollupCacheReadBlocks'],
    ProfileEvents['TimeSeriesRollupCacheWrittenBlocks'], ProfileEvents['TimeSeriesRollupCacheReadPoints'],
    ProfileEvents['TimeSeriesRollupCacheWrittenPoints'], ProfileEvents['TimeSeriesRollupCacheCoalescedScans']
FROM system.query_log
WHERE event_date >= yesterday() AND type = 'QueryFinish' AND current_database = currentDatabase()
    AND startsWith(log_comment, 'blocks_')
ORDER BY log_comment
SETTINGS max_block_size = 65536, enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
DROP TABLE ts_blocks;
