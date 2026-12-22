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
