DROP TABLE IF EXISTS t_aggregating_arena;
DROP TABLE IF EXISTS t_aggregating_insert;
DROP TABLE IF EXISTS t_summing_arena;
DROP TABLE IF EXISTS t_coalescing_arena;

CREATE TABLE t_aggregating_arena
(
    key UInt64,
    vals SimpleAggregateFunction(groupArrayArray, Array(UInt64)),
    str SimpleAggregateFunction(max, String)
)
ENGINE = AggregatingMergeTree ORDER BY key
SETTINGS max_bytes_to_merge_at_max_space_in_pool = 1, max_bytes_to_merge_at_min_space_in_pool = 1;

INSERT INTO t_aggregating_arena SELECT number, [number], '' FROM numbers(10000) SETTINGS optimize_on_insert = 0, async_insert = 0;
INSERT INTO t_aggregating_arena SELECT number, [number + 1, number + 2], '' FROM numbers(10000) SETTINGS optimize_on_insert = 0, async_insert = 0;
INSERT INTO t_aggregating_arena SELECT 5000, range(2000), repeat('x', 10000) SETTINGS optimize_on_insert = 0, async_insert = 0;

SELECT count(), sum(length(vals)), sum(arraySum(vals)), max(length(vals)), sum(length(str)) FROM t_aggregating_arena FINAL
SETTINGS max_threads = 1, enable_parallel_replicas = 0, log_comment = '06050_aggregating_final';

OPTIMIZE TABLE t_aggregating_arena FINAL;
SELECT count(), sum(length(vals)), sum(arraySum(vals)), max(length(vals)), sum(length(str)) FROM t_aggregating_arena;

CREATE TABLE t_aggregating_insert
(
    key UInt64,
    vals SimpleAggregateFunction(groupArrayArray, Array(UInt64)),
    str SimpleAggregateFunction(max, String)
)
ENGINE = AggregatingMergeTree ORDER BY key
SETTINGS max_bytes_to_merge_at_max_space_in_pool = 1, max_bytes_to_merge_at_min_space_in_pool = 1;

INSERT INTO t_aggregating_insert
SELECT number % 10000, [number], '' FROM numbers(20000)
SETTINGS max_block_size = 65536, min_insert_block_size_rows = 65536, optimize_on_insert = 1, max_insert_threads = 1, async_insert = 0, log_comment = '06050_aggregating_insert';

SELECT count(), sum(length(vals)), sum(arraySum(vals)) FROM t_aggregating_insert;

CREATE TABLE t_summing_arena (key UInt64, vals SimpleAggregateFunction(groupArrayArray, Array(UInt64)), n UInt64)
ENGINE = SummingMergeTree ORDER BY key
SETTINGS max_bytes_to_merge_at_max_space_in_pool = 1, max_bytes_to_merge_at_min_space_in_pool = 1;

INSERT INTO t_summing_arena SELECT number, [number], 1 FROM numbers(10000) SETTINGS optimize_on_insert = 0, async_insert = 0;
INSERT INTO t_summing_arena SELECT number, [number + 1], 1 FROM numbers(10000) SETTINGS optimize_on_insert = 0, async_insert = 0;

OPTIMIZE TABLE t_summing_arena FINAL;
SELECT count(), sum(length(vals)), sum(arraySum(vals)), sum(n) FROM t_summing_arena;

CREATE TABLE t_coalescing_arena (key UInt64, str Nullable(String))
ENGINE = CoalescingMergeTree ORDER BY key
SETTINGS max_bytes_to_merge_at_max_space_in_pool = 1, max_bytes_to_merge_at_min_space_in_pool = 1;

INSERT INTO t_coalescing_arena SELECT number, repeat('a', 100) FROM numbers(10000) SETTINGS optimize_on_insert = 0, async_insert = 0;
INSERT INTO t_coalescing_arena SELECT number, NULL FROM numbers(10000) SETTINGS optimize_on_insert = 0, async_insert = 0;

SELECT count(), sum(length(str)) FROM t_coalescing_arena FINAL
SETTINGS max_threads = 1, enable_parallel_replicas = 0, log_comment = '06050_coalescing_final';

OPTIMIZE TABLE t_coalescing_arena FINAL;
SELECT count(), sum(length(str)) FROM t_coalescing_arena;

SYSTEM FLUSH LOGS query_log, part_log;

SELECT log_comment, ProfileEvents['ArenaAllocChunks'] < 1000
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish' AND is_initial_query
    AND log_comment IN ('06050_aggregating_final', '06050_aggregating_insert', '06050_coalescing_final')
ORDER BY log_comment;

SELECT table, count() > 0 AND max(ProfileEvents['ArenaAllocChunks']) < 1000
FROM system.part_log
WHERE database = currentDatabase() AND event_date >= yesterday() AND event_type = 'MergeParts'
    AND table IN ('t_aggregating_arena', 't_coalescing_arena', 't_summing_arena')
GROUP BY table
ORDER BY table;

DROP TABLE t_aggregating_arena;
DROP TABLE t_aggregating_insert;
DROP TABLE t_summing_arena;
DROP TABLE t_coalescing_arena;
