-- When counting the compressed blocks read takes more ranges than `automatic_parallel_replicas_max_counted_ranges`,
-- the bytes of the ranges kept are counted and the ranges freed, and the counting goes on. The statistics are recorded,
-- so the next run is decided by the cost model. A block read both before and after the ranges are freed is counted
-- twice, so the input is at least what a run with no limit measures.

DROP TABLE IF EXISTS t_autopr_input_ranges;

CREATE TABLE t_autopr_input_ranges (key UInt64, value String) ENGINE = MergeTree ORDER BY key
SETTINGS index_granularity = 128, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
-- Ten parts of two files each: the read keeps a range of each file, which is more than the limit of the runs below.
SYSTEM STOP MERGES t_autopr_input_ranges;
INSERT INTO t_autopr_input_ranges SELECT number, toString(number) FROM numbers(10000) SETTINGS max_block_size = 10000, min_insert_block_size_rows = 10000;
INSERT INTO t_autopr_input_ranges SELECT number, toString(number) FROM numbers(10000, 10000) SETTINGS max_block_size = 10000, min_insert_block_size_rows = 10000;
INSERT INTO t_autopr_input_ranges SELECT number, toString(number) FROM numbers(20000, 10000) SETTINGS max_block_size = 10000, min_insert_block_size_rows = 10000;
INSERT INTO t_autopr_input_ranges SELECT number, toString(number) FROM numbers(30000, 10000) SETTINGS max_block_size = 10000, min_insert_block_size_rows = 10000;
INSERT INTO t_autopr_input_ranges SELECT number, toString(number) FROM numbers(40000, 10000) SETTINGS max_block_size = 10000, min_insert_block_size_rows = 10000;
INSERT INTO t_autopr_input_ranges SELECT number, toString(number) FROM numbers(50000, 10000) SETTINGS max_block_size = 10000, min_insert_block_size_rows = 10000;
INSERT INTO t_autopr_input_ranges SELECT number, toString(number) FROM numbers(60000, 10000) SETTINGS max_block_size = 10000, min_insert_block_size_rows = 10000;
INSERT INTO t_autopr_input_ranges SELECT number, toString(number) FROM numbers(70000, 10000) SETTINGS max_block_size = 10000, min_insert_block_size_rows = 10000;
INSERT INTO t_autopr_input_ranges SELECT number, toString(number) FROM numbers(80000, 10000) SETTINGS max_block_size = 10000, min_insert_block_size_rows = 10000;
INSERT INTO t_autopr_input_ranges SELECT number, toString(number) FROM numbers(90000, 10000) SETTINGS max_block_size = 10000, min_insert_block_size_rows = 10000;

SET enable_parallel_replicas = 1, automatic_parallel_replicas_mode = 1,
    parallel_replicas_local_plan = 1, parallel_replicas_for_non_replicated_merge_tree = 1,
    max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost';
SET automatic_parallel_replicas_min_bytes_per_replica = 0;
-- The runs must select the same granules, see `05332_autopr_min_bytes_per_replica_events`.
SET use_query_condition_cache = 0;

SELECT key % 10 AS k, max(value) FROM t_autopr_input_ranges GROUP BY k FORMAT Null
SETTINGS automatic_parallel_replicas_max_counted_ranges = 1, log_comment = 'autopr_input_ranges_1_limited_collect';
SELECT key % 10 AS k, max(value) FROM t_autopr_input_ranges GROUP BY k FORMAT Null
SETTINGS automatic_parallel_replicas_max_counted_ranges = 1, log_comment = 'autopr_input_ranges_2_limited_evaluated';
-- Another query, with statistics of its own, over the same read.
SELECT key % 11 AS k, max(value) FROM t_autopr_input_ranges GROUP BY k FORMAT Null
SETTINGS automatic_parallel_replicas_max_counted_ranges = 0, log_comment = 'autopr_input_ranges_3_unlimited_collect';

SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SYSTEM FLUSH LOGS query_log;

SELECT log_comment,
       ProfileEvents['AutoParallelReplicasNoStatistics'] AS collected,
       ProfileEvents['AutoParallelReplicasCostModelEvaluated'] AS evaluated,
       ProfileEvents['RuntimeDataflowStatisticsCountedRangesLimitReached'] > 0 AS limit_reached
FROM system.query_log
WHERE (event_date >= yesterday()) AND (event_time >= (NOW() - toIntervalMinute(15)))
    AND (current_database = currentDatabase())
    AND startsWith(log_comment, 'autopr_input_ranges_')
    AND (type = 'QueryFinish') AND is_initial_query
ORDER BY log_comment;

SELECT sumIf(ProfileEvents['RuntimeDataflowStatisticsInputBytes'], log_comment = 'autopr_input_ranges_1_limited_collect')
    >= sumIf(ProfileEvents['RuntimeDataflowStatisticsInputBytes'], log_comment = 'autopr_input_ranges_3_unlimited_collect')
    AND sumIf(ProfileEvents['RuntimeDataflowStatisticsInputBytes'], log_comment = 'autopr_input_ranges_3_unlimited_collect') > 0
FROM system.query_log
WHERE (event_date >= yesterday()) AND (event_time >= (NOW() - toIntervalMinute(15)))
    AND (current_database = currentDatabase())
    AND startsWith(log_comment, 'autopr_input_ranges_')
    AND (type = 'QueryFinish') AND is_initial_query;

DROP TABLE t_autopr_input_ranges;
