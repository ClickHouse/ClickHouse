-- Plan-based parallel replicas run the right side of a join that reads a `Memory`, temporary or `Log` table, which cannot be
-- serialized, on the initiator into a temporary table, as for a `GLOBAL JOIN`, and the join runs on the replicas. A temporary
-- table of the session exists only on the initiator, so its join returns the right result only if the replicas get its rows.
-- Over `max_rows_to_transfer`, the query fails, as with query-based parallel replicas. Any other side stays on the initiator.

DROP TABLE IF EXISTS jm_fact;
DROP TABLE IF EXISTS jm_dim;
DROP TABLE IF EXISTS jm_log;

CREATE TABLE jm_fact (k UInt64, x UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE jm_dim (k UInt64, v UInt64) ENGINE = Memory;
CREATE TABLE jm_log (k UInt64, v UInt64) ENGINE = Log;
CREATE TEMPORARY TABLE jm_tmp (k UInt64, v UInt64);
INSERT INTO jm_fact SELECT number, number * 10 FROM numbers(1000);
INSERT INTO jm_dim SELECT number, number * 100 FROM numbers(500);
INSERT INTO jm_log SELECT number, number * 100 FROM numbers(500);
INSERT INTO jm_tmp SELECT number, number * 100 FROM numbers(500);

SET enable_parallel_replicas = 1;
SET max_parallel_replicas = 3;
SET cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost';
SET parallel_replicas_for_non_replicated_merge_tree = 1;
SET parallel_replicas_plan_based = 1;
SET automatic_parallel_replicas_mode = 0;
SET parallel_replicas_local_plan = 1;
SET query_plan_optimize_join_order_randomize = 0;
SET query_plan_join_swap_table = 'false';

SELECT 'memory', count(), sum(jm_dim.v) FROM jm_fact JOIN jm_dim ON jm_fact.k = jm_dim.k;
SELECT 'memory steps:', arrayStringConcat(groupArray(step), ' ')
FROM (
    SELECT trimLeft(explain) AS step
    FROM (EXPLAIN actions = 0, pretty = 0, description = 0
          SELECT count(), sum(jm_dim.v) FROM jm_fact JOIN jm_dim ON jm_fact.k = jm_dim.k)
    WHERE step IN ('Union', 'Join', 'ReadFromMemoryStorage', 'ReadFromMergeTree', 'ReadFromParallelReplicas')
);

SELECT 'temporary', count(), sum(jm_tmp.v) FROM jm_fact JOIN jm_tmp ON jm_fact.k = jm_tmp.k;

SELECT 'log', count(), sum(jm_log.v) FROM jm_fact JOIN jm_log ON jm_fact.k = jm_log.k;
SELECT 'log steps:', arrayStringConcat(groupArray(step), ' ')
FROM (
    SELECT trimLeft(explain) AS step
    FROM (EXPLAIN actions = 0, pretty = 0, description = 0
          SELECT count(), sum(jm_log.v) FROM jm_fact JOIN jm_log ON jm_fact.k = jm_log.k)
    WHERE step IN ('Union', 'Join', 'ReadFromMemoryStorage', 'ReadFromMergeTree', 'ReadFromParallelReplicas')
);

SELECT 'subquery', count(), sum(d.v)
FROM jm_fact JOIN (SELECT k, v + 1 AS v FROM jm_dim WHERE k % 2 = 0) AS d ON jm_fact.k = d.k;

SELECT 'subquery with IN', count(), sum(d.v)
FROM jm_fact JOIN (SELECT k, v FROM jm_dim WHERE k IN (SELECT k FROM jm_log WHERE k < 100)) AS d ON jm_fact.k = d.k;

-- The set of the `IN` on the other side cannot be shipped, so the whole plan runs on the initiator, and reads the table that the
-- broadcast side was written into.
SELECT 'set that cannot be shipped', count(), sum(jm_dim.v)
FROM jm_fact JOIN jm_dim ON jm_fact.k = jm_dim.k WHERE jm_fact.x IN (SELECT v FROM jm_log);

-- The temporary table keeps the rows, not the totals, so a side with totals stays on the initiator.
SELECT 'totals';
SELECT f.k, r.v FROM jm_fact AS f ALL LEFT JOIN (SELECT k, sum(v) AS v FROM jm_dim GROUP BY k WITH TOTALS) AS r USING (k)
WHERE f.k < 3 ORDER BY f.k;

-- A materialized CTE is filled above the join, after the plan is optimized, so a side that reads it stays on the initiator.
SELECT 'materialized CTE';
WITH d AS MATERIALIZED (SELECT k, v FROM jm_dim)
SELECT count(), sum(r.v) FROM jm_fact INNER JOIN (SELECT k, v FROM d UNION ALL SELECT k, v FROM d) AS r USING (k)
SETTINGS enable_materialized_cte = 1;

-- The set of the `IN` pushed down into the side is built when the query runs, so the side stays on the initiator.
SELECT 'filter with a set of the outer query', count() FROM jm_fact JOIN jm_log ON jm_fact.k = jm_log.k WHERE jm_log.v IN (SELECT 100);

-- The fragment is resolved with the query context of the view, which holds the temporary table.
DROP VIEW IF EXISTS jm_fact_v;
CREATE VIEW jm_fact_v DEFINER = default SQL SECURITY DEFINER AS SELECT k FROM jm_fact;
SELECT 'view with SQL SECURITY DEFINER', count(), sum(jm_log.v) FROM jm_fact_v AS f JOIN jm_log ON f.k = jm_log.k;

-- The branches of a union have different query contexts. The fragment is sent with the query context of one of them, which
-- gets the temporary tables of all the joins of the fragment.
SELECT 'join over a union', count(), sum(jm_log.v)
FROM (SELECT k FROM jm_fact UNION ALL SELECT k FROM jm_fact_v) AS f JOIN jm_log ON f.k = jm_log.k;
SELECT 'join over a union, no local plan', count(), sum(jm_log.v)
FROM (SELECT k FROM jm_fact UNION ALL SELECT k FROM jm_fact_v) AS f JOIN jm_log ON f.k = jm_log.k
SETTINGS parallel_replicas_local_plan = 0;
SELECT 'union of joins', count()
FROM (SELECT f.k FROM jm_fact AS f JOIN jm_log ON f.k = jm_log.k UNION ALL SELECT f.k FROM jm_fact_v AS f JOIN jm_log ON f.k = jm_log.k);
SELECT 'union of joins, no local plan', count()
FROM (SELECT f.k FROM jm_fact AS f JOIN jm_log ON f.k = jm_log.k UNION ALL SELECT f.k FROM jm_fact_v AS f JOIN jm_log ON f.k = jm_log.k)
SETTINGS parallel_replicas_local_plan = 0;
DROP VIEW jm_fact_v;

-- A read of a system table that disables parallel replicas.
SELECT 'system table', count() > 0 FROM jm_fact LEFT JOIN (SELECT length(name) AS k FROM system.functions) AS f ON jm_fact.k = f.k;

SELECT count(), sum(jm_dim.v) FROM jm_fact JOIN jm_dim ON jm_fact.k = jm_dim.k SETTINGS max_rows_to_transfer = 100; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

DROP TABLE jm_fact;
DROP TABLE jm_dim;
DROP TABLE jm_log;
