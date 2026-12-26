-- Huge values of settings must not lead to unsigned integer overflows (checked by UBSan).

DROP TABLE IF EXISTS t_marks;
CREATE TABLE t_marks (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 1;
INSERT INTO t_marks VALUES (1), (2);
SELECT sum(x) FROM t_marks SETTINGS max_threads = 2, merge_tree_min_read_task_size = 18446744073709551615,
    use_statistics_for_sum_avg_aggregation = 0;
SELECT x FROM t_marks ORDER BY x SETTINGS max_threads = 2, optimize_read_in_order = 1, merge_tree_min_read_task_size = 18446744073709551615;
DROP TABLE t_marks;

SELECT * FROM format(BSONEachRow, 'x Int32', unhex('0c0000001078000100000000'))
SETTINGS max_threads = 1, max_parsing_threads = 2, input_format_parallel_parsing = 1,
    min_chunk_bytes_for_parallel_parsing = 18446744073709551615, max_memory_usage = 0, max_memory_usage_for_user = 0;

DROP TABLE IF EXISTS t_threads;
CREATE TABLE t_threads (k UInt64) ENGINE = MergeTree PARTITION BY intDiv(k, 100) ORDER BY k SETTINGS index_granularity = 1;
INSERT INTO t_threads SELECT number FROM numbers(300);

-- Q4: MergeTreeReadPool, 2 threads x (2^64 - 1).
SELECT sum(k) FROM t_threads SETTINGS max_threads = 2, merge_tree_min_read_task_size = 18446744073709551615,
    allow_prefetched_read_pool_for_local_filesystem = 0, use_statistics_for_sum_avg_aggregation = 0,
    merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0;

-- Q5, Q6: the ranges of a patch part, split into read tasks, when the read starts past its first granule
-- (in the middle of the key range, so also with a reversed primary key).
-- Each case runs the same read with the default task size and with 2^64 - 1; both must see the update.
DROP TABLE IF EXISTS t_patch_v2;
CREATE TABLE t_patch_v2 (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 64, index_granularity_bytes = 0, enable_block_number_column = 1, enable_block_offset_column = 1,
    apply_patches_on_merge = 0, remove_unused_patch_parts = 0, patch_parts_version = 'v2', min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;
SYSTEM STOP MERGES t_patch_v2;
INSERT INTO t_patch_v2 SELECT number, number FROM numbers(100000) SETTINGS insert_keeper_fault_injection_probability = 0;
UPDATE t_patch_v2 SET v = v + 1 WHERE 1 SETTINGS enable_lightweight_update = 1, apply_patch_parts = 1;
SELECT count(), sum(v) FROM t_patch_v2 WHERE k >= 25000 AND k < 75000 SETTINGS enable_lightweight_update = 1, apply_patch_parts = 1;
SELECT count(), sum(v) FROM t_patch_v2 WHERE k >= 25000 AND k < 75000 SETTINGS enable_lightweight_update = 1, apply_patch_parts = 1,
    merge_tree_min_read_task_size = 18446744073709551615;
DROP TABLE t_patch_v2;

DROP TABLE IF EXISTS t_patch_v1;
CREATE TABLE t_patch_v1 (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 64, index_granularity_bytes = 0, enable_block_number_column = 1, enable_block_offset_column = 1,
    apply_patches_on_merge = 0, remove_unused_patch_parts = 0, patch_parts_version = 'v1', min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;
SYSTEM STOP MERGES t_patch_v1;
INSERT INTO t_patch_v1 SELECT number, number FROM numbers(100000) SETTINGS insert_keeper_fault_injection_probability = 0;
UPDATE t_patch_v1 SET v = v + 1 WHERE 1 SETTINGS enable_lightweight_update = 1, apply_patch_parts = 1;
SELECT count(), sum(v) FROM t_patch_v1 WHERE k >= 25000 AND k < 75000 SETTINGS enable_lightweight_update = 1, apply_patch_parts = 1;
SELECT count(), sum(v) FROM t_patch_v1 WHERE k >= 25000 AND k < 75000 SETTINGS enable_lightweight_update = 1, apply_patch_parts = 1,
    merge_tree_min_read_task_size = 18446744073709551615;
DROP TABLE t_patch_v1;

SET enable_parallel_replicas = 2, automatic_parallel_replicas_mode = 0, max_parallel_replicas = 3,
    parallel_replicas_for_non_replicated_merge_tree = 1,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost';

-- Q1: parallel replicas, 2 threads x 2^63 = 2^64.
SELECT sum(k) FROM t_threads SETTINGS max_threads = 2, merge_tree_min_read_task_size = 9223372036854775808,
    use_statistics_for_sum_avg_aggregation = 0;
-- Q2: parallel replicas, 3 threads x (2^63 - 2), the reported signature.
SELECT sum(k) FROM t_threads SETTINGS max_threads = 3, merge_tree_min_rows_for_concurrent_read = 9223372036854775806,
    use_statistics_for_sum_avg_aggregation = 0;
-- Q3: parallel replicas reading in order (one pool per replica), 2 threads x 2^63.
SELECT k FROM t_threads ORDER BY k LIMIT 3 SETTINGS max_threads = 2, optimize_read_in_order = 1,
    parallel_replicas_local_plan = 0, merge_tree_min_read_task_size = 9223372036854775808;

DROP TABLE t_threads;
