-- An `IN` subquery on a primary key column is built during planning for the index analysis. When its
-- source holds the set of a nested `IN` subquery, the source cannot be cloned. It must still run as a
-- distributed plan: its table is read by the tasks of the query, not by the initiator.

CREATE TABLE t_outer (k UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE t_mid (id UInt64, val UInt64) ENGINE = MergeTree ORDER BY id;
CREATE TABLE t_inner (id UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_outer SELECT number FROM numbers(1000);
INSERT INTO t_mid SELECT number, number * 3 FROM numbers(1000);
INSERT INTO t_inner SELECT number FROM numbers(100);

SET make_distributed_plan = 1, distributed_plan_execute_locally = 1, enable_parallel_replicas = 0, max_rows_to_group_by = 0;
SET allow_correlated_subqueries = 0, rewrite_in_to_join = 0;
-- The set must be built during planning for the index analysis of `t_outer`.
SET use_index_for_in_with_subqueries = 1, use_query_condition_cache = 0;

SELECT '-- results match local execution';
SELECT count() FROM t_outer WHERE k IN (SELECT val FROM t_mid WHERE id IN (SELECT id FROM t_inner WHERE id < 50))
    SETTINGS distributed_plan_fallback_to_local_execution = 0, log_comment = '06300_nested_in';
SELECT count() FROM t_outer WHERE k IN (SELECT val FROM t_mid WHERE id IN (SELECT id FROM t_inner WHERE id < 50))
    SETTINGS make_distributed_plan = 0;

SYSTEM FLUSH LOGS query_log;

-- The initiator's row reports the rows its tasks read. With a local build of the set, the initiator also reads all
-- 1000 rows of `t_mid` itself, on top of them.
-- The parts of the log table are merged in the background, and a merge during a read through a distributed plan
-- fails the query, so the log table is read without it.
SELECT '-- the initiator does not read the set source table';
WITH (
    SELECT (query_id, read_rows)
    FROM system.query_log
    WHERE event_date >= yesterday() AND type = 'QueryFinish' AND current_database = currentDatabase()
        AND log_comment = '06300_nested_in' AND is_initial_query
    ORDER BY event_time_microseconds DESC LIMIT 1
) AS initiator
SELECT sum(read_rows) = initiator.2
FROM system.query_log
WHERE event_date >= yesterday() AND type = 'QueryFinish' AND initial_query_id = initiator.1 AND query_id LIKE '%::%'
SETTINGS make_distributed_plan = 0;

-- `WITH TOTALS` in the set source cannot run as a distributed plan: the set builds locally, or the query
-- throws when the fallback to local execution is disabled, as for an `IN` that is not used by the index analysis.
SELECT '-- unsupported set source';
SELECT count() FROM t_outer WHERE k IN (SELECT val FROM t_mid WHERE id IN (SELECT id FROM t_inner WHERE id < 50) GROUP BY val WITH TOTALS)
    SETTINGS distributed_plan_fallback_to_local_execution = 1;
SELECT count() FROM t_outer WHERE k IN (SELECT val FROM t_mid WHERE id IN (SELECT id FROM t_inner WHERE id < 50) GROUP BY val WITH TOTALS)
    SETTINGS distributed_plan_fallback_to_local_execution = 0; -- { serverError SUPPORT_IS_DISABLED }
SELECT count() FROM t_outer WHERE k IN (SELECT val FROM t_mid WHERE id IN (SELECT id FROM t_inner WHERE id < 50) GROUP BY val WITH TOTALS)
    SETTINGS distributed_plan_fallback_to_local_execution = 0, use_index_for_in_with_subqueries = 0; -- { serverError SUPPORT_IS_DISABLED }
