-- When a conjunct stays in WHERE, the step above the read takes the conditions that moved to PREWHERE as columns named
-- after their expressions. The value `now64()` was folded to is in those names, and it must not get into the key of the
-- statistics of automatic parallel replicas: the next execution would not find them.
-- Each case uses its own window, so that it collects its own statistics.

DROP TABLE IF EXISTS t_autopr_now_moved;

CREATE TABLE t_autopr_now_moved (k UInt64, ts DateTime64(3)) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_autopr_now_moved SELECT number, now64(3) - toIntervalSecond(number) FROM numbers(100000);

SET enable_analyzer = 1, enable_parallel_replicas = 1, automatic_parallel_replicas_mode = 1,
    parallel_replicas_local_plan = 1, parallel_replicas_for_non_replicated_merge_tree = 1,
    max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    automatic_parallel_replicas_min_bytes_per_replica = 0, serialize_query_plan = 0;
SET optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;
-- An expression compiled once it has run often enough, by this or a concurrent run of the test, is another expression to
-- the statistics and to the matching of the plans.
SET compile_expressions = 0;
-- An aggregation that spills to disk merges on a path that collects no statistics.
SET max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;

-- A constant, and a call that reads no column.
SELECT k % 10, count() FROM t_autopr_now_moved WHERE ts >= now64(3) - INTERVAL 1 DAY AND 1 = 1 GROUP BY k % 10
FORMAT Null SETTINGS log_comment = 'moved_constant_1';
SELECT k % 10, count() FROM t_autopr_now_moved WHERE ts >= now64(3) - INTERVAL 1 DAY AND 1 = 1 GROUP BY k % 10
FORMAT Null SETTINGS log_comment = 'moved_constant_2';
SELECT k % 10, count() FROM t_autopr_now_moved WHERE ts >= now64(3) - INTERVAL 2 DAY AND rand() % 1 = 0 GROUP BY k % 10
FORMAT Null SETTINGS log_comment = 'moved_rand_1';
SELECT k % 10, count() FROM t_autopr_now_moved WHERE ts >= now64(3) - INTERVAL 2 DAY AND rand() % 1 = 0 GROUP BY k % 10
FORMAT Null SETTINGS log_comment = 'moved_rand_2';

-- Another window, another column and another comparison are still told apart.
SELECT k % 10, count() FROM t_autopr_now_moved WHERE ts >= now64(3) - INTERVAL 3 DAY AND 1 = 1 GROUP BY k % 10
FORMAT Null SETTINGS log_comment = 'moved_other_window';
SELECT k % 10, count() FROM t_autopr_now_moved WHERE k >= 1000 AND 1 = 1 GROUP BY k % 10
FORMAT Null SETTINGS log_comment = 'moved_other_column';
SELECT k % 10, count() FROM t_autopr_now_moved WHERE k <= 1000 AND 1 = 1 GROUP BY k % 10
FORMAT Null SETTINGS log_comment = 'moved_other_comparison';

-- So is which of the two moved conditions the step above the read uses once more.
SELECT k >= 10 AS c, count() FROM t_autopr_now_moved WHERE k >= 10 AND k <= 90000 AND ts >= now64(3) - INTERVAL 4 DAY AND 1 = 1 GROUP BY c
FORMAT Null SETTINGS log_comment = 'moved_reused_condition_1';
SELECT k <= 90000 AS c, count() FROM t_autopr_now_moved WHERE k >= 10 AND k <= 90000 AND ts >= now64(3) - INTERVAL 4 DAY AND 1 = 1 GROUP BY c
FORMAT Null SETTINGS log_comment = 'moved_reused_condition_2';
SELECT k >= 10 AS c, count() FROM t_autopr_now_moved WHERE k >= 10 AND k <= 90000 AND ts >= now64(3) - INTERVAL 4 DAY AND 1 = 1 GROUP BY c
FORMAT Null SETTINGS log_comment = 'moved_reused_condition_3';

SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SYSTEM FLUSH LOGS query_log;

-- A first run collects, a repeated one reuses what it collected.
SELECT log_comment,
       ProfileEvents['AutoParallelReplicasPlansNotComparable'] AS not_comparable,
       ProfileEvents['AutoParallelReplicasNoStatistics'] AS no_statistics,
       ProfileEvents['AutoParallelReplicasCostModelEvaluated'] AS cost_model_evaluated
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - toIntervalMinute(15)
  AND current_database = currentDatabase() AND type = 'QueryFinish'
  -- `moved_` cannot collide with the comment the test harness sets, which starts with the test name
  AND log_comment LIKE 'moved_%'
  -- the replicas run sub-queries under the same comment; keep only the initiating query
  AND query_id = initial_query_id
ORDER BY log_comment;

DROP TABLE t_autopr_now_moved;
