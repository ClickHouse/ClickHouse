-- Automatic parallel replicas identify an input of a lambda by the argument or the captured column it binds to, not by
-- the order the body reads its inputs in: `x -> x < k` and `x -> k < x` must not share statistics.

DROP TABLE IF EXISTS t_autopr_lambda_operands;

CREATE TABLE t_autopr_lambda_operands (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_autopr_lambda_operands SELECT number FROM numbers(100000);

SET enable_analyzer = 1, enable_parallel_replicas = 1, automatic_parallel_replicas_mode = 1,
    parallel_replicas_local_plan = 1, parallel_replicas_for_non_replicated_merge_tree = 1,
    max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    automatic_parallel_replicas_min_bytes_per_replica = 0, serialize_query_plan = 0;
-- An expression compiled once it has run often enough is another expression to the statistics and to the matching of
-- the plans.
SET compile_expressions = 0;
-- An aggregation that spills to disk merges on a path that collects no statistics.
SET max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;

SELECT k % 10, count() FROM t_autopr_lambda_operands WHERE arrayExists(x -> x < k, [toUInt64(2000)]) GROUP BY k % 10
FORMAT Null SETTINGS log_comment = 'operands_where_1';
SELECT k % 10, count() FROM t_autopr_lambda_operands WHERE arrayExists(x -> k < x, [toUInt64(2000)]) GROUP BY k % 10
FORMAT Null SETTINGS log_comment = 'operands_where_2';
SELECT k % 10, count() FROM t_autopr_lambda_operands WHERE arrayExists(x -> x < k, [toUInt64(2000)]) GROUP BY k % 10
FORMAT Null SETTINGS log_comment = 'operands_where_3';

-- The same in PREWHERE.
SELECT k % 10, count() FROM t_autopr_lambda_operands PREWHERE arrayExists(x -> x < k, [toUInt64(3000)]) GROUP BY k % 10
FORMAT Null SETTINGS log_comment = 'operands_prewhere_1';
SELECT k % 10, count() FROM t_autopr_lambda_operands PREWHERE arrayExists(x -> k < x, [toUInt64(3000)]) GROUP BY k % 10
FORMAT Null SETTINGS log_comment = 'operands_prewhere_2';
SELECT k % 10, count() FROM t_autopr_lambda_operands PREWHERE arrayExists(x -> x < k, [toUInt64(3000)]) GROUP BY k % 10
FORMAT Null SETTINGS log_comment = 'operands_prewhere_3';

SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SYSTEM FLUSH LOGS query_log;

-- The first two queries each collect their own statistics, and the third reuses those of the first.
SELECT log_comment,
       ProfileEvents['AutoParallelReplicasPlansNotComparable'] AS not_comparable,
       ProfileEvents['AutoParallelReplicasNoStatistics'] AS no_statistics
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - toIntervalMinute(15)
  AND current_database = currentDatabase() AND type = 'QueryFinish'
  -- `operands_` cannot collide with the comment the test harness sets, which starts with the test name
  AND log_comment LIKE 'operands_%'
  -- the replicas run sub-queries under the same comment; keep only the initiating query
  AND query_id = initial_query_id
ORDER BY log_comment;

DROP TABLE t_autopr_lambda_operands;
