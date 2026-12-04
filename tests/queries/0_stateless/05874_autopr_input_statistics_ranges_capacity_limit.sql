-- `automatic_parallel_replicas_max_counted_ranges` is charged by the ranges of compressed blocks a query keeps: a
-- budget that admits the first ranges of both files of the read is exhausted by their disjoint ranges. The ranges are
-- then counted and freed, and the counting goes on. No block of a disjoint range is read again, so the input measured
-- is the same as with no limit, and the statistics are recorded: the next run is decided by the cost model.

DROP TABLE IF EXISTS t_autopr_ranges_capacity;
DROP TABLE IF EXISTS t_autopr_ranges_capacity_parts;

-- One compressed block per granule, and the skip index keeps every other granule, so each of the two files read
-- yields one disjoint range per selected granule. The number of rows is a multiple of 256, so the granules split
-- `key % 256` in halves with a descending key too (`force_primary_key_reverse_order`).
CREATE TABLE t_autopr_ranges_capacity
(
    key UInt64,
    value String,
    INDEX i_half key % 256 TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree ORDER BY key
SETTINGS index_granularity = 128, index_granularity_bytes = 0, min_compress_block_size = 1,
    min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_autopr_ranges_capacity SELECT number, toString(number) FROM numbers(102400);

CREATE TABLE t_autopr_ranges_capacity_parts AS t_autopr_ranges_capacity;
SYSTEM STOP MERGES t_autopr_ranges_capacity_parts;
INSERT INTO t_autopr_ranges_capacity_parts SELECT number, toString(number) FROM numbers(0, 25600)
    SETTINGS max_block_size = 25600, min_insert_block_size_rows = 25600, max_insert_block_size = 25600;
INSERT INTO t_autopr_ranges_capacity_parts SELECT number, toString(number) FROM numbers(25600, 25600)
    SETTINGS max_block_size = 25600, min_insert_block_size_rows = 25600, max_insert_block_size = 25600;
INSERT INTO t_autopr_ranges_capacity_parts SELECT number, toString(number) FROM numbers(51200, 25600)
    SETTINGS max_block_size = 25600, min_insert_block_size_rows = 25600, max_insert_block_size = 25600;
INSERT INTO t_autopr_ranges_capacity_parts SELECT number, toString(number) FROM numbers(76800, 25600)
    SETTINGS max_block_size = 25600, min_insert_block_size_rows = 25600, max_insert_block_size = 25600;

SET enable_parallel_replicas = 1, automatic_parallel_replicas_mode = 1,
    parallel_replicas_local_plan = 1, parallel_replicas_for_non_replicated_merge_tree = 1,
    max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost';
SET automatic_parallel_replicas_min_bytes_per_replica = 0;
-- The runs must select the same granules, see `05332_autopr_min_bytes_per_replica_events`.
SET use_query_condition_cache = 0;
-- The filter is written as `PREWHERE`: under `parallel_replicas_plan_based = 1`, a filter that `optimize_move_to_prewhere`
-- moves makes the plans not comparable, and no statistics are collected.

-- The two files read yield hundreds of disjoint ranges, which is more than the limit.
SELECT key % 10 AS k, max(value) FROM t_autopr_ranges_capacity PREWHERE key % 256 < 128 GROUP BY k FORMAT Null
SETTINGS automatic_parallel_replicas_max_counted_ranges = 100, log_comment = 'autopr_ranges_capacity_1_limited_collect';
SELECT key % 10 AS k, max(value) FROM t_autopr_ranges_capacity PREWHERE key % 256 < 128 GROUP BY k FORMAT Null
SETTINGS automatic_parallel_replicas_max_counted_ranges = 100, log_comment = 'autopr_ranges_capacity_2_limited_evaluated';
-- Another query, with statistics of its own, over the same read.
SELECT key % 11 AS k, max(value) FROM t_autopr_ranges_capacity PREWHERE key % 256 < 128 GROUP BY k FORMAT Null
SETTINGS automatic_parallel_replicas_max_counted_ranges = 0, log_comment = 'autopr_ranges_capacity_3_unlimited_collect';

-- One step of a reader reads the whole part and adds all its ranges at once. They are charged as the ranges grow, so
-- the ranges kept exceed the limit by at most one growth, not by the ranges of the step.
SELECT key % 12 AS k, max(value) FROM t_autopr_ranges_capacity PREWHERE key % 256 < 128 GROUP BY k FORMAT Null
SETTINGS automatic_parallel_replicas_max_counted_ranges = 100, max_threads = 1, max_block_size = 102400,
    preferred_block_size_bytes = 0, log_comment = 'autopr_ranges_capacity_4_one_step';

-- A join over a table of four parts: the ranges are in several shards, and those of both sides are charged against the
-- same limit. The build side is read before the probe side, so its ranges, kept in a registry whose reads are done,
-- must be freed by the sweeps of the probe side.
-- The join order is pinned: a randomized one collects no statistics. One thread, so that no reader appends while a sweep
-- runs, which may keep more ranges than the bound below.
SELECT a.key % 13 AS k, max(b.value)
FROM (SELECT key FROM t_autopr_ranges_capacity_parts PREWHERE key % 256 < 128) AS a
INNER JOIN (SELECT key, value FROM t_autopr_ranges_capacity_parts PREWHERE key % 256 < 128) AS b ON a.key = b.key
GROUP BY k FORMAT Null
SETTINGS automatic_parallel_replicas_max_counted_ranges = 100, join_algorithm = 'hash', query_plan_join_swap_table = false,
    query_plan_optimize_join_order_randomize = 0, max_threads = 1,
    log_comment = 'autopr_ranges_capacity_5_join_limited';
SELECT a.key % 14 AS k, max(b.value)
FROM (SELECT key FROM t_autopr_ranges_capacity_parts PREWHERE key % 256 < 128) AS a
INNER JOIN (SELECT key, value FROM t_autopr_ranges_capacity_parts PREWHERE key % 256 < 128) AS b ON a.key = b.key
GROUP BY k FORMAT Null
SETTINGS automatic_parallel_replicas_max_counted_ranges = 0, join_algorithm = 'hash', query_plan_join_swap_table = false,
    query_plan_optimize_join_order_randomize = 0, max_threads = 1,
    log_comment = 'autopr_ranges_capacity_6_join_unlimited';

SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SYSTEM FLUSH LOGS query_log;

SELECT log_comment,
       ProfileEvents['AutoParallelReplicasNoStatistics'] AS collected,
       ProfileEvents['AutoParallelReplicasCostModelEvaluated'] AS evaluated,
       ProfileEvents['RuntimeDataflowStatisticsCountedRangesLimitReached'] > 0 AS limit_reached
FROM system.query_log
WHERE (event_date >= yesterday()) AND (event_time >= (NOW() - toIntervalMinute(15)))
    AND (current_database = currentDatabase())
    AND startsWith(log_comment, 'autopr_ranges_capacity_')
    AND (type = 'QueryFinish') AND is_initial_query
ORDER BY log_comment;

SELECT sumIf(ProfileEvents['RuntimeDataflowStatisticsInputBytes'], log_comment = 'autopr_ranges_capacity_1_limited_collect')
    = sumIf(ProfileEvents['RuntimeDataflowStatisticsInputBytes'], log_comment = 'autopr_ranges_capacity_3_unlimited_collect')
    AND sumIf(ProfileEvents['RuntimeDataflowStatisticsInputBytes'], log_comment = 'autopr_ranges_capacity_3_unlimited_collect') > 0
FROM system.query_log
WHERE (event_date >= yesterday()) AND (event_time >= (NOW() - toIntervalMinute(15)))
    AND (current_database = currentDatabase())
    AND startsWith(log_comment, 'autopr_ranges_capacity_')
    AND (type = 'QueryFinish') AND is_initial_query;

SELECT ProfileEvents['RuntimeDataflowStatisticsCountedRanges']
    <= 2 * 100 * (ProfileEvents['RuntimeDataflowStatisticsCountedRangesLimitReached'] + 1)
FROM system.query_log
WHERE (event_date >= yesterday()) AND (event_time >= (NOW() - toIntervalMinute(15)))
    AND (current_database = currentDatabase())
    AND log_comment = 'autopr_ranges_capacity_4_one_step'
    AND (type = 'QueryFinish') AND is_initial_query;

SELECT sumIf(ProfileEvents['RuntimeDataflowStatisticsInputBytes'], log_comment = 'autopr_ranges_capacity_5_join_limited')
    = sumIf(ProfileEvents['RuntimeDataflowStatisticsInputBytes'], log_comment = 'autopr_ranges_capacity_6_join_unlimited')
    AND sumIf(ProfileEvents['RuntimeDataflowStatisticsInputBytes'], log_comment = 'autopr_ranges_capacity_6_join_unlimited') > 0
    AND sumIf(ProfileEvents['RuntimeDataflowStatisticsCountedRanges'], log_comment = 'autopr_ranges_capacity_5_join_limited')
        <= 2 * 100 * (sumIf(ProfileEvents['RuntimeDataflowStatisticsCountedRangesLimitReached'], log_comment = 'autopr_ranges_capacity_5_join_limited') + 1)
FROM system.query_log
WHERE (event_date >= yesterday()) AND (event_time >= (NOW() - toIntervalMinute(15)))
    AND (current_database = currentDatabase())
    AND startsWith(log_comment, 'autopr_ranges_capacity_')
    AND (type = 'QueryFinish') AND is_initial_query;

DROP TABLE t_autopr_ranges_capacity;
DROP TABLE t_autopr_ranges_capacity_parts;
