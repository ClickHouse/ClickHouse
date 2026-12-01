-- Automatic parallel replicas key their statistics on a constant folded from `now64()` by the expression it was folded
-- from. The constants that expression reads are part of it: an alias defined elsewhere must not make two windows of
-- different length share statistics. And a filter on the current time hoisted out of a lambda must not keep the
-- statistics from being reused.

DROP TABLE IF EXISTS t_autopr_now_inputs;

CREATE TABLE t_autopr_now_inputs (k UInt64, ts DateTime64(3)) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_autopr_now_inputs SELECT number, now64(3) - toIntervalSecond(number) FROM numbers(100000);

SET enable_analyzer = 1, enable_parallel_replicas = 1, automatic_parallel_replicas_mode = 1,
    parallel_replicas_local_plan = 1, parallel_replicas_for_non_replicated_merge_tree = 1,
    max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    automatic_parallel_replicas_min_bytes_per_replica = 0, serialize_query_plan = 0;
-- An expression compiled once it has run often enough, by this or a concurrent run of the test, is another expression to
-- the statistics and to the matching of the plans.
SET compile_expressions = 0;
-- An aggregation that spills to disk merges on a path that collects no statistics.
SET max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;

WITH 1 AS hours SELECT k % 10, count() FROM t_autopr_now_inputs WHERE ts >= now64(3) - toIntervalHour(hours) GROUP BY k % 10
FORMAT Null SETTINGS log_comment = 'inputs_alias_1';
WITH 1 AS hours SELECT k % 10, count() FROM t_autopr_now_inputs WHERE ts >= now64(3) - toIntervalHour(hours) GROUP BY k % 10
FORMAT Null SETTINGS log_comment = 'inputs_alias_2';
WITH 24 AS hours SELECT k % 10, count() FROM t_autopr_now_inputs WHERE ts >= now64(3) - toIntervalHour(hours) GROUP BY k % 10
FORMAT Null SETTINGS log_comment = 'inputs_alias_3';

-- The same through a scalar subquery.
WITH 2 AS hours SELECT k % 10, count() FROM t_autopr_now_inputs WHERE ts >= (SELECT now64(3) - toIntervalHour(hours)) GROUP BY k % 10
FORMAT Null SETTINGS log_comment = 'inputs_scalar_1';
WITH 2 AS hours SELECT k % 10, count() FROM t_autopr_now_inputs WHERE ts >= (SELECT now64(3) - toIntervalHour(hours)) GROUP BY k % 10
FORMAT Null SETTINGS log_comment = 'inputs_scalar_2';
WITH 48 AS hours SELECT k % 10, count() FROM t_autopr_now_inputs WHERE ts >= (SELECT now64(3) - toIntervalHour(hours)) GROUP BY k % 10
FORMAT Null SETTINGS log_comment = 'inputs_scalar_3';

-- `ts > now64(3) - INTERVAL 9 DAY` does not depend on `x`, so it is computed outside the lambda and captured.
SELECT k % 10, count() FROM t_autopr_now_inputs WHERE arrayExists(x -> x > k AND ts > now64(3) - INTERVAL 9 DAY, [k + 1]) GROUP BY k % 10
FORMAT Null SETTINGS log_comment = 'inputs_capture_1';
SELECT k % 10, count() FROM t_autopr_now_inputs WHERE arrayExists(x -> x > k AND ts > now64(3) - INTERVAL 9 DAY, [k + 1]) GROUP BY k % 10
FORMAT Null SETTINGS log_comment = 'inputs_capture_2';
SELECT k % 10, count() FROM t_autopr_now_inputs WHERE arrayExists(x -> x > k AND ts > now64(3) - INTERVAL 10 DAY, [k + 1]) GROUP BY k % 10
FORMAT Null SETTINGS log_comment = 'inputs_capture_3';

SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SYSTEM FLUSH LOGS query_log;

-- The first run collects, the second reuses what it collected, and the third, with another window, collects its own.
SELECT log_comment,
       ProfileEvents['AutoParallelReplicasPlansNotComparable'] AS not_comparable,
       ProfileEvents['AutoParallelReplicasNoStatistics'] AS no_statistics,
       ProfileEvents['AutoParallelReplicasCostModelEvaluated'] AS cost_model_evaluated
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - toIntervalMinute(15)
  AND current_database = currentDatabase() AND type = 'QueryFinish'
  -- `inputs_` cannot collide with the comment the test harness sets, which starts with the test name
  AND log_comment LIKE 'inputs_%'
  -- the replicas run sub-queries under the same comment; keep only the initiating query
  AND query_id = initial_query_id
ORDER BY log_comment;

DROP TABLE t_autopr_now_inputs;
