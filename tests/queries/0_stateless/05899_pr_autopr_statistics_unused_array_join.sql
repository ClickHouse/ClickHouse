-- An `arrayJoin` multiplies the rows even when nothing uses its result, so the statistics key of the expression
-- that computes it must tell apart two of them that differ in the number of rows only. Otherwise the second query
-- below would reuse the statistics of the first, whose output is 200 times smaller, and decide by them instead of
-- collecting its own: `AutoParallelReplicasNoStatistics` is counted for a query that collects.

DROP TABLE IF EXISTS t_autopr_unused_array_join;

CREATE TABLE t_autopr_unused_array_join (key UInt64) ENGINE = MergeTree ORDER BY key;
INSERT INTO t_autopr_unused_array_join SELECT number FROM numbers(2000);

-- `arrayJoin` stays a function in the expression instead of becoming an `ArrayJoin` step, and its unused result
-- stays in the expression.
SET query_plan_lower_array_join_function = 0, query_plan_remove_unused_columns = 0;
-- The table is far below `automatic_parallel_replicas_min_bytes_per_replica`.
SET enable_parallel_replicas = 1, automatic_parallel_replicas_mode = 1, parallel_replicas_local_plan = 1,
    parallel_replicas_for_non_replicated_merge_tree = 1, max_parallel_replicas = 3,
    automatic_parallel_replicas_min_bytes_per_replica = 0,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost';

SELECT key FROM (SELECT key, arrayJoin(range(key % 2)) AS x FROM t_autopr_unused_array_join)
FORMAT Null SETTINGS log_comment = '05899_pr_autopr_statistics_unused_array_join_1';

SELECT key FROM (SELECT key, arrayJoin(range(key % 200)) AS x FROM t_autopr_unused_array_join)
FORMAT Null SETTINGS log_comment = '05899_pr_autopr_statistics_unused_array_join_2';

SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SYSTEM FLUSH LOGS query_log;

SELECT log_comment, ProfileEvents['AutoParallelReplicasNoStatistics'] AS collected
FROM system.query_log
WHERE (event_date >= yesterday()) AND (event_time >= (NOW() - toIntervalMinute(15)))
    AND (current_database = currentDatabase())
    AND (log_comment LIKE '05899\_pr\_autopr\_statistics\_unused\_array\_join\_%')
    AND (type = 'QueryFinish') AND is_initial_query
ORDER BY log_comment
FORMAT TSVWithNames;

DROP TABLE t_autopr_unused_array_join;
