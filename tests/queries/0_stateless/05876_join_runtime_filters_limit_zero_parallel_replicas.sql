-- Tags: no-fasttest
-- no-fasttest: needs the test cluster for parallel replicas.

-- A join below a `LIMIT 0` gets no runtime filter, and the replicas of plan-based parallel replicas, which optimize
-- their part of the plan without that `LIMIT`, must not add one either.

SET enable_join_runtime_filters = 1;
SET join_runtime_filter_min_probe_rows = 0;
SET join_algorithm = 'full_sorting_merge,hash';
SET query_plan_join_swap_table = 'false';
SET query_plan_optimize_join_order_randomize = 0;

SET enable_parallel_replicas = 1;
SET parallel_replicas_for_non_replicated_merge_tree = 1;
SET max_parallel_replicas = 3;
SET cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost';
SET parallel_replicas_plan_based = 1;
SET automatic_parallel_replicas_mode = 0;
-- Without the initiator's local plan every row comes from a replica, so a replica receives the query even under `LIMIT 0`.
SET parallel_replicas_local_plan = 0;

DROP TABLE IF EXISTS t_probe;
DROP TABLE IF EXISTS t_build;

CREATE TABLE t_probe (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE t_build (k UInt64, w UInt64) ENGINE = MergeTree ORDER BY k;

INSERT INTO t_probe SELECT number, number FROM numbers(10000);
INSERT INTO t_build SELECT number * 2, number FROM numbers(5);

SELECT * FROM (SELECT p.v, b.w FROM t_probe AS p INNER JOIN t_build AS b USING k) LIMIT 0
SETTINGS log_comment = '05876_join_runtime_filters_pr_limit_0';

-- Under `LIMIT 1` a replica does plan a filter, so the check below can see one.
SELECT * FROM (SELECT p.v, b.w FROM t_probe AS p INNER JOIN t_build AS b USING k) LIMIT 1 FORMAT Null
SETTINGS log_comment = '05876_join_runtime_filters_pr_limit_1';

SYSTEM FLUSH LOGS query_log, text_log;

SELECT
    initial.log_comment,
    countIf(t.message LIKE 'Runtime filter%will be built%') > 0 AS replica_planned_runtime_filter
FROM
(
    SELECT query_id, log_comment FROM system.query_log
    WHERE event_date >= yesterday() AND current_database = currentDatabase() AND is_initial_query AND type = 'QueryFinish'
        AND log_comment IN ('05876_join_runtime_filters_pr_limit_0', '05876_join_runtime_filters_pr_limit_1')
) AS initial
LEFT JOIN
(
    SELECT DISTINCT initial_query_id, query_id FROM system.query_log WHERE event_date >= yesterday() AND NOT is_initial_query
) AS secondary ON secondary.initial_query_id = initial.query_id
LEFT JOIN
(
    SELECT query_id, message FROM system.text_log WHERE event_date >= yesterday() AND query_id != '' AND message LIKE 'Runtime filter%'
) AS t ON t.query_id = secondary.query_id
GROUP BY initial.log_comment
ORDER BY initial.log_comment
SETTINGS enable_parallel_replicas = 0, max_rows_to_read = 0;

DROP TABLE t_probe;
DROP TABLE t_build;
