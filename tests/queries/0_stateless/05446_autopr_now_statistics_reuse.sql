-- A filter on the current time must not keep automatic parallel replicas from reusing statistics: their key takes
-- a folded `now64()` as the expression it was folded from, not by the value, which differs between two executions.
-- Windows of different length must still be told apart, also when the length comes from a constant defined elsewhere.
-- Each case uses its own window, so that it collects its own statistics.

DROP TABLE IF EXISTS t_autopr_now;
DROP TABLE IF EXISTS t_autopr_now_dim;
DROP TABLE IF EXISTS t_autopr_now_ctrl;

CREATE TABLE t_autopr_now (k UInt64, ts DateTime64(3)) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_autopr_now SELECT number, now64(3) - toIntervalSecond(number) FROM numbers(100000);

CREATE TABLE t_autopr_now_dim (k UInt64, valid_from DateTime64(3), valid_to DateTime64(3)) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_autopr_now_dim SELECT number, now64(3) - INTERVAL 1 DAY, now64(3) + INTERVAL 1 DAY FROM numbers(1000);

CREATE TABLE t_autopr_now_ctrl (v UInt64) ENGINE = MergeTree ORDER BY v;
INSERT INTO t_autopr_now_ctrl VALUES (50000);

SET enable_analyzer = 1, enable_parallel_replicas = 1, automatic_parallel_replicas_mode = 1,
    parallel_replicas_local_plan = 1, parallel_replicas_for_non_replicated_merge_tree = 1,
    max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    automatic_parallel_replicas_min_bytes_per_replica = 0, serialize_query_plan = 0;
-- An expression compiled once it has run often enough, by this or a concurrent run of the test, is another expression to
-- the statistics and to the matching of the plans.
SET compile_expressions = 0;
-- An aggregation that spills to disk merges on a path that collects no statistics.
SET max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;
-- The query condition cache keys `x -> x < k` and `x -> k < x` alike, so after one the other reads fewer rows than the
-- statistics were collected on, which counts as drift: https://github.com/ClickHouse/ClickHouse/issues/139553
SET use_query_condition_cache = 0;

SELECT k % 10, count() FROM t_autopr_now WHERE ts >= now64(3) - INTERVAL 1 DAY GROUP BY k % 10
FORMAT Null SETTINGS log_comment = 'now_1_day_1';
SELECT k % 10, count() FROM t_autopr_now WHERE ts >= now64(3) - INTERVAL 1 DAY GROUP BY k % 10
FORMAT Null SETTINGS log_comment = 'now_1_day_2';
SELECT k % 10, count() FROM t_autopr_now WHERE ts >= now64(3) - INTERVAL 1 HOUR GROUP BY k % 10
FORMAT Null SETTINGS log_comment = 'now_1_hour';

-- The same holds when the constant reaches the filter through a lambda or a column of a subquery.
SELECT k % 10, count() FROM t_autopr_now WHERE arrayExists(x -> x >= now64(3) - INTERVAL 3 DAY, [ts]) GROUP BY k % 10
FORMAT Null SETTINGS log_comment = 'now_lambda_1';
SELECT k % 10, count() FROM t_autopr_now WHERE arrayExists(x -> x >= now64(3) - INTERVAL 3 DAY, [ts]) GROUP BY k % 10
FORMAT Null SETTINGS log_comment = 'now_lambda_2';
SELECT k % 10, count() FROM (SELECT k, ts, now64(3) - INTERVAL 5 DAY AS cutoff FROM t_autopr_now) WHERE ts >= cutoff GROUP BY k % 10
FORMAT Null SETTINGS log_comment = 'now_subquery_1';
SELECT k % 10, count() FROM (SELECT k, ts, now64(3) - INTERVAL 5 DAY AS cutoff FROM t_autopr_now) WHERE ts >= cutoff GROUP BY k % 10
FORMAT Null SETTINGS log_comment = 'now_subquery_2';
-- Or when the arithmetic is on the result of a scalar subquery, which is deterministic within the query.
SELECT k % 10, count() FROM t_autopr_now WHERE ts >= (SELECT now64(9)) - INTERVAL 6 DAY GROUP BY k % 10
FORMAT Null SETTINGS log_comment = 'now_scalar_outer_1';
SELECT k % 10, count() FROM t_autopr_now WHERE ts >= (SELECT now64(9)) - INTERVAL 6 DAY GROUP BY k % 10
FORMAT Null SETTINGS log_comment = 'now_scalar_outer_2';

-- A scalar subquery without such a call is keyed by its value, which changes only with the data: after the data
-- changes, the filter is another one, with statistics of its own.
SELECT k % 10, count() FROM t_autopr_now WHERE k > (SELECT max(v) FROM t_autopr_now_ctrl) GROUP BY k % 10
FORMAT Null SETTINGS log_comment = 'now_scalar_data_1';
TRUNCATE TABLE t_autopr_now_ctrl;
INSERT INTO t_autopr_now_ctrl VALUES (90000);
SELECT k % 10, count() FROM t_autopr_now WHERE k > (SELECT max(v) FROM t_autopr_now_ctrl) GROUP BY k % 10
FORMAT Null SETTINGS log_comment = 'now_scalar_data_2';
SELECT k % 10, count() FROM t_autopr_now WHERE k > (SELECT max(v) FROM t_autopr_now_ctrl) GROUP BY k % 10
FORMAT Null SETTINGS log_comment = 'now_scalar_data_3';

-- The constants the folded expression reads are part of it: an alias defined elsewhere must not make two windows of
-- different length share statistics.
WITH 10 AS hours SELECT k % 10, count() FROM t_autopr_now WHERE ts >= now64(3) - toIntervalHour(hours) GROUP BY k % 10
FORMAT Null SETTINGS log_comment = 'now_with_1';
WITH 10 AS hours SELECT k % 10, count() FROM t_autopr_now WHERE ts >= now64(3) - toIntervalHour(hours) GROUP BY k % 10
FORMAT Null SETTINGS log_comment = 'now_with_2';
WITH 240 AS hours SELECT k % 10, count() FROM t_autopr_now WHERE ts >= now64(3) - toIntervalHour(hours) GROUP BY k % 10
FORMAT Null SETTINGS log_comment = 'now_with_3';

-- The same through a scalar subquery.
WITH 20 AS hours SELECT k % 10, count() FROM t_autopr_now WHERE ts >= (SELECT now64(3) - toIntervalHour(hours)) GROUP BY k % 10
FORMAT Null SETTINGS log_comment = 'now_with_scalar_1';
WITH 20 AS hours SELECT k % 10, count() FROM t_autopr_now WHERE ts >= (SELECT now64(3) - toIntervalHour(hours)) GROUP BY k % 10
FORMAT Null SETTINGS log_comment = 'now_with_scalar_2';
WITH 480 AS hours SELECT k % 10, count() FROM t_autopr_now WHERE ts >= (SELECT now64(3) - toIntervalHour(hours)) GROUP BY k % 10
FORMAT Null SETTINGS log_comment = 'now_with_scalar_3';

-- The inputs of a lambda are told apart by what they bind to, not by the order the body reads them in:
-- `x -> x < k` and `x -> k < x` must not share statistics. `WHERE` is keyed through `ActionsDAG::serialize`,
-- `PREWHERE` through `ActionsDAG::updateHash`.
SELECT k % 10, count() FROM t_autopr_now WHERE arrayExists(x -> x < k, [toUInt64(2000)]) GROUP BY k % 10
FORMAT Null SETTINGS log_comment = 'now_operands_where_1';
SELECT k % 10, count() FROM t_autopr_now WHERE arrayExists(x -> k < x, [toUInt64(2000)]) GROUP BY k % 10
FORMAT Null SETTINGS log_comment = 'now_operands_where_2';
SELECT k % 10, count() FROM t_autopr_now WHERE arrayExists(x -> x < k, [toUInt64(2000)]) GROUP BY k % 10
FORMAT Null SETTINGS log_comment = 'now_operands_where_3';
SELECT k % 10, count() FROM t_autopr_now PREWHERE arrayExists(x -> x < k, [toUInt64(3000)]) GROUP BY k % 10
FORMAT Null SETTINGS log_comment = 'now_operands_prewhere_1';
SELECT k % 10, count() FROM t_autopr_now PREWHERE arrayExists(x -> k < x, [toUInt64(3000)]) GROUP BY k % 10
FORMAT Null SETTINGS log_comment = 'now_operands_prewhere_2';
SELECT k % 10, count() FROM t_autopr_now PREWHERE arrayExists(x -> x < k, [toUInt64(3000)]) GROUP BY k % 10
FORMAT Null SETTINGS log_comment = 'now_operands_prewhere_3';

-- A condition on the current time in `JOIN ON` is pushed down to the side it reads. A random join order would make the
-- two plans of automatic parallel replicas differ.
SELECT count() FROM t_autopr_now AS f INNER JOIN t_autopr_now_dim AS d
    ON f.k = d.k AND d.valid_from <= now64(3) AND now64(3) < d.valid_to
FORMAT Null SETTINGS query_plan_optimize_join_order_randomize = 0, query_plan_join_swap_table = false, log_comment = 'now_join_on_1';
SELECT count() FROM t_autopr_now AS f INNER JOIN t_autopr_now_dim AS d
    ON f.k = d.k AND d.valid_from <= now64(3) AND now64(3) < d.valid_to
FORMAT Null SETTINGS query_plan_optimize_join_order_randomize = 0, query_plan_join_swap_table = false, log_comment = 'now_join_on_2';

SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SYSTEM FLUSH LOGS query_log;

-- A first run collects, a repeated one reuses what it collected, and another window collects its own.
SELECT log_comment,
       ProfileEvents['AutoParallelReplicasPlansNotComparable'] AS not_comparable,
       ProfileEvents['AutoParallelReplicasNoStatistics'] AS no_statistics,
       ProfileEvents['AutoParallelReplicasCostModelEvaluated'] AS cost_model_evaluated
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - toIntervalMinute(15)
  AND current_database = currentDatabase() AND type = 'QueryFinish'
  -- `now_` cannot collide with the comment the test harness sets, which starts with the test name
  AND log_comment LIKE 'now_%'
  -- the replicas run sub-queries under the same comment; keep only the initiating query
  AND query_id = initial_query_id
ORDER BY log_comment;

DROP TABLE t_autopr_now;
DROP TABLE t_autopr_now_dim;
DROP TABLE t_autopr_now_ctrl;
