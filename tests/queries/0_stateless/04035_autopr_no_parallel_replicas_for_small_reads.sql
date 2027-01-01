-- Verify that automatic parallel replicas are not enabled for queries that read very little data.
-- The cost model takes it that a read keeps every thread of every replica busy, which needs a read task
-- (at least `merge_tree_min_read_task_size` marks) for each of them. A read of a few rows has no such
-- number of tasks, and dividing its input_bytes by `max_threads * replicas` would trigger parallel
-- replicas for a query that cannot benefit from them.

DROP TABLE IF EXISTS t;

CREATE TABLE t(key UInt64, value String) ENGINE = MergeTree ORDER BY key;

SET enable_parallel_replicas=1, automatic_parallel_replicas_mode=1, parallel_replicas_local_plan=1, parallel_replicas_index_analysis_only_on_coordinator=1,
    parallel_replicas_for_non_replicated_merge_tree=1, max_parallel_replicas=3, cluster_for_parallel_replicas='test_cluster_one_shard_three_replicas_localhost';

SET max_threads=4;
SET max_bytes_before_external_group_by=0, max_bytes_ratio_before_external_group_by=0;
SET automatic_parallel_replicas_min_bytes_per_replica=0;
-- This test asserts the task check itself (it sets
-- `automatic_parallel_replicas_min_bytes_per_replica` to 0, so the check is the only thing keeping a
-- small read local), so it must run with the check on. The `AutoParallelReplicas` stateless jobs turn
-- it off in their server profile, and `no-random-settings` gives no protection against a server
-- profile.
SET automatic_parallel_replicas_ignore_thresholds=0;
-- Both lookups must read the same ranges, so that the second one finds the statistics the first one
-- collected. The query condition cache can narrow the ranges of the second lookup: with a `DESC` key
-- (randomized `force_primary_key_reverse_order`), the primary key analysis of the first lookup selects
-- two marks, and the cache then drops one of them, so the second lookup has another statistics key.
SET use_query_condition_cache=0;

INSERT INTO t SELECT number, toString(number) FROM numbers(1e6);

-- Query 0: point lookup, collect statistics (cache is empty).
-- Only a handful of rows are read thanks to the primary key index.
SELECT key FROM t WHERE key = 42 FORMAT Null SETTINGS log_comment='04035_autopr_no_pr_for_small_reads_query_0';

-- Query 1: same point lookup, statistics available.
-- The read is a single mark, less than one task, while 4 threads on each of 3 replicas need 12.
-- Parallel replicas should NOT be enabled.
SELECT key FROM t WHERE key = 42 FORMAT Null SETTINGS log_comment='04035_autopr_no_pr_for_small_reads_query_1';

SET enable_parallel_replicas=0, automatic_parallel_replicas_mode=0;

SYSTEM FLUSH LOGS query_log;

SELECT log_comment, ProfileEvents['RuntimeDataflowStatisticsInputBytes'] > 0 AS stats_collected, ProfileEvents['ParallelReplicasUsedCount'] > 0 AS pr_used
FROM system.query_log
WHERE (event_date >= yesterday()) AND (event_time >= (NOW() - toIntervalMinute(15))) AND (current_database = currentDatabase()) AND (log_comment LIKE '04035_autopr_no_pr_for_small_reads_query_%') AND (type = 'QueryFinish')
ORDER BY log_comment
FORMAT TSVWithNames;

DROP TABLE t;
