-- Tags: no-shared-merge-tree
-- no-shared-merge-tree: the engine does not support versions of the sorting key

-- A read in order that is coordinated between parallel replicas keeps the order also when a data part is sorted
-- by a previous sorting key: the coordinator hands out the marks of such a part in many requests, in the order
-- of the marks, which is not the order of the sorting key of the table. A replica sorts all the rows that it reads
-- from such a part before it returns any of them, so `ORDER BY ... LIMIT` cannot stop on the first slices.

SET allow_experimental_modify_sorting_key = 1;
-- The setting changes what `MODIFY ORDER BY` does to the key, and the old part has to keep the previous key.
SET force_primary_key_reverse_order = 0;

DROP TABLE IF EXISTS t_modify_key_pr_slices;
DROP TABLE IF EXISTS t_modify_key_pr_two_rows;

CREATE TABLE t_modify_key_pr_slices (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a
SETTINGS index_granularity = 10, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, merge_parts_with_previous_sorting_key = 0;

SYSTEM STOP MERGES t_modify_key_pr_slices;

-- The rows with the smallest values of the new key are in the last marks of the part.
INSERT INTO t_modify_key_pr_slices SELECT number, 20000 - number FROM numbers(20000);
ALTER TABLE t_modify_key_pr_slices MODIFY ORDER BY b;

SELECT 'parts', count(), sum(marks) > 1000, groupUniqArray(sorting_key_version)
FROM system.parts WHERE database = currentDatabase() AND table = 't_modify_key_pr_slices' AND active;

SET optimize_read_in_order = 1, max_threads = 2, max_block_size = 10;
SET merge_tree_min_read_task_size = 1, merge_tree_min_bytes_per_task_for_remote_reading = 1;
SET merge_tree_min_rows_for_concurrent_read = 1, merge_tree_min_bytes_for_concurrent_read = 1;
SET merge_tree_min_rows_for_concurrent_read_for_remote_filesystem = 1, merge_tree_min_bytes_for_concurrent_read_for_remote_filesystem = 1;

SELECT 'without parallel replicas';
SET enable_parallel_replicas = 0;

SELECT a, b FROM t_modify_key_pr_slices ORDER BY b LIMIT 3;
SELECT a, b FROM t_modify_key_pr_slices ORDER BY b DESC LIMIT 3;
SELECT a, b FROM t_modify_key_pr_slices WHERE a % 7 = 3 ORDER BY b LIMIT 3;
SELECT count(), sum(b), groupArray(b) = arraySort(groupArray(b)) FROM (SELECT b FROM t_modify_key_pr_slices ORDER BY b);

SELECT 'with parallel replicas';
SET enable_parallel_replicas = 1, max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_min_number_of_rows_per_replica = 0,
    automatic_parallel_replicas_mode = 0;

SELECT a, b FROM t_modify_key_pr_slices ORDER BY b LIMIT 3 SETTINGS log_comment = '06025_forward';
SELECT a, b FROM t_modify_key_pr_slices ORDER BY b DESC LIMIT 3 SETTINGS log_comment = '06025_reverse';
SELECT a, b FROM t_modify_key_pr_slices WHERE a % 7 = 3 ORDER BY b LIMIT 3 SETTINGS log_comment = '06025_filter';
SELECT count(), sum(b), groupArray(b) = arraySort(groupArray(b)) FROM (SELECT b FROM t_modify_key_pr_slices ORDER BY b);

-- The part was handed out in many requests, not as a whole.
SYSTEM FLUSH LOGS query_log;

SELECT log_comment, ProfileEvents['ParallelReplicasNumRequests'] > 10
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish' AND is_initial_query
    AND log_comment IN ('06025_forward', '06025_reverse', '06025_filter')
ORDER BY log_comment;

-- Two rows in two marks: the first mark has the greater value of the new key.
CREATE TABLE t_modify_key_pr_two_rows (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a
SETTINGS index_granularity = 1, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, merge_parts_with_previous_sorting_key = 0;

SYSTEM STOP MERGES t_modify_key_pr_two_rows;

INSERT INTO t_modify_key_pr_two_rows VALUES (1, 100), (2, 0);
ALTER TABLE t_modify_key_pr_two_rows MODIFY ORDER BY b;

SELECT 'two rows';
SELECT a, b FROM t_modify_key_pr_two_rows ORDER BY b LIMIT 1 SETTINGS enable_parallel_replicas = 0;
SELECT a, b FROM t_modify_key_pr_two_rows ORDER BY b LIMIT 1;
SELECT a, b FROM t_modify_key_pr_two_rows ORDER BY b DESC LIMIT 1 SETTINGS enable_parallel_replicas = 0;
SELECT a, b FROM t_modify_key_pr_two_rows ORDER BY b DESC LIMIT 1;

DROP TABLE t_modify_key_pr_slices;
DROP TABLE t_modify_key_pr_two_rows;
