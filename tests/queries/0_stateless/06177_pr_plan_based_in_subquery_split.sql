-- Plan-based parallel replicas lift the split through the step that builds the `IN` sets of a subquery, so the aggregation,
-- the join or the sort above the subquery runs on the replicas. The sets are built at the root of the plan, as for an `IN`
-- of the outer query, and the replicas build their own from the plans the fragment carries.
-- https://github.com/ClickHouse/ClickHouse/issues/141124

DROP TABLE IF EXISTS t_in;
DROP TABLE IF EXISTS t_in2;
DROP VIEW IF EXISTS v_in;

CREATE TABLE t_in (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1024;
CREATE TABLE t_in2 (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1024;
INSERT INTO t_in SELECT number FROM numbers(100000);
INSERT INTO t_in2 SELECT number FROM numbers(100000);
CREATE VIEW v_in AS SELECT k FROM t_in WHERE k IN (SELECT k FROM t_in2 WHERE k % 7 = 0);

SET enable_analyzer = 1, enable_parallel_replicas = 1, parallel_replicas_plan_based = 1, automatic_parallel_replicas_mode = 0,
    max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_min_number_of_rows_per_replica = 0,
    parallel_replicas_local_plan = 0;

-- The plan of the shipped fragment is printed in the rows after `ReadFromParallelReplicas`, the steps of the initiator before it.
SELECT 'aggregation is shipped';
SELECT countIf(explain LIKE '%MergingAggregated%') > 0
FROM (EXPLAIN SELECT count() FROM (SELECT k FROM t_in WHERE k IN (SELECT k FROM t_in2)));

SELECT 'join is shipped';
WITH groupArray(explain) AS e, arrayFirstIndex(x -> x LIKE '%ReadFromParallelReplicas%', e) AS split
SELECT split > 0, NOT arrayExists(x -> x LIKE '%Join%', arraySlice(e, 1, split)), arrayExists(x -> x LIKE '%Join%', arraySlice(e, split + 1))
FROM (EXPLAIN SELECT count() FROM (SELECT * FROM t_in WHERE k IN (SELECT k FROM t_in2 WHERE k < 1000)) AS a JOIN t_in2 USING k);

SELECT 'sort is shipped';
WITH groupArray(explain) AS e, arrayFirstIndex(x -> x LIKE '%ReadFromParallelReplicas%', e) AS split
SELECT split > 0, arrayExists(x -> x LIKE '%Sorting%', arraySlice(e, split + 1))
FROM (EXPLAIN SELECT k FROM (SELECT k FROM t_in WHERE k IN (SELECT k FROM t_in2)) ORDER BY k DESC LIMIT 3);

SELECT 'aggregation over a view and a union branch is shipped';
SELECT countIf(explain LIKE '%MergingAggregated%') > 0 FROM (EXPLAIN SELECT count() FROM v_in);
SELECT countIf(explain LIKE '%MergingAggregated%') > 0
FROM (EXPLAIN SELECT count() FROM (SELECT k FROM t_in WHERE k IN (SELECT k FROM t_in2 WHERE k < 10) UNION ALL SELECT k FROM t_in2));

SELECT 'a set that cannot be shipped keeps the read local';
SELECT countIf(explain LIKE '%ReadFromParallelReplicas%')
FROM (EXPLAIN SELECT count() FROM (SELECT k FROM t_in WHERE k IN (SELECT toUInt64(x % 100000) FROM generateRandom('x UInt32', 1) LIMIT 100)));

SELECT 'a set that cannot be shipped on the broadcast side keeps the join local, the read is distributed';
SELECT countIf(explain LIKE '%ReadFromParallelReplicas%') > 0
FROM (EXPLAIN SELECT count() FROM t_in AS a
    JOIN (SELECT k FROM t_in2 WHERE k IN (SELECT toUInt64(x % 100000) FROM generateRandom('x UInt32', 1) LIMIT 100)) AS b USING k
    SETTINGS query_plan_optimize_join_order_randomize = 0, query_plan_join_swap_table = 'false');

-- The same results as on a single server, with and without the local replica.
SELECT 'results';
SELECT * FROM
(
    SELECT 'count', count(), sum(k) FROM (SELECT k FROM t_in WHERE k IN (SELECT k FROM t_in2 WHERE k % 7 = 0))
    UNION ALL
    SELECT 'join', count(), sum(a.k) FROM (SELECT * FROM t_in WHERE k IN (SELECT k FROM t_in2 WHERE k < 1000)) AS a JOIN t_in2 USING k
    UNION ALL
    SELECT 'not in', count(), sum(k) FROM (SELECT k FROM t_in WHERE k NOT IN (SELECT k FROM t_in2 WHERE k % 2 = 0))
    UNION ALL
    SELECT 'view', count(), sum(k) FROM v_in
    UNION ALL
    SELECT 'limit 0', count(), sum(k) FROM (SELECT k FROM t_in WHERE k IN (SELECT k FROM t_in2) LIMIT 0)
    UNION ALL
    SELECT 'unshippable set on the broadcast side', count(), sum(k) FROM t_in AS a
    JOIN (SELECT k FROM t_in2 WHERE k IN (SELECT toUInt64(x % 100000) FROM generateRandom('x UInt32', 1) LIMIT 100)) AS b USING k
    UNION ALL
    SELECT 'outer and subquery', count(), sum(k) FROM (SELECT k FROM t_in WHERE k IN (SELECT k FROM t_in2 WHERE k % 7 = 0))
    WHERE k IN (SELECT k FROM t_in2 WHERE k % 3 = 0)
)
ORDER BY 1
SETTINGS parallel_replicas_local_plan = 0;

SELECT k FROM (SELECT k FROM t_in WHERE k IN (SELECT k FROM t_in2 WHERE k % 7 = 0)) ORDER BY k DESC LIMIT 3 SETTINGS parallel_replicas_local_plan = 0;

-- The set of a subquery that returns no rows is not built: it is not moved to the root of the plan, so the top step is not
-- `CreatingSets`. Without `use_index_for_in_with_subqueries = 0`, the index analysis builds it anyway.
SELECT 'limit 0 on the broadcast side';
SELECT arrayFirst(x -> match(x, '^[A-Z][A-Za-z]*$'), groupArray(explain))
FROM (EXPLAIN description = 0 SELECT count(), sum(b.k) FROM t_in AS a
    ALL LEFT JOIN (SELECT k FROM t_in2 WHERE k IN (SELECT k FROM t_in2 WHERE k < 10) LIMIT 0) AS b USING k
    SETTINGS use_index_for_in_with_subqueries = 0, parallel_replicas_local_plan = 0);
SELECT count(), sum(b.k) FROM t_in AS a
ALL LEFT JOIN (SELECT k FROM t_in2 WHERE k IN (SELECT k FROM t_in2 WHERE k < 10) LIMIT 0) AS b USING k
SETTINGS use_index_for_in_with_subqueries = 0, parallel_replicas_local_plan = 0;

-- The sets of a subquery read a materialized CTE, which is materialized before them.
WITH c AS MATERIALIZED (SELECT number AS k FROM numbers(10))
SELECT 'materialized CTE in the sets', count() FROM (SELECT k FROM t_in WHERE k IN (SELECT k FROM c WHERE k < 3) OR k IN (SELECT k FROM c WHERE k > 8))
SETTINGS enable_materialized_cte = 1, use_index_for_in_with_subqueries = 0, parallel_replicas_local_plan = 0;

WITH c AS MATERIALIZED (SELECT number AS k FROM numbers(1000))
SELECT 'materialized CTE in the outer query', count(), sum(k) FROM (SELECT k FROM t_in WHERE k IN (SELECT k FROM t_in2 WHERE k % 7 = 0))
WHERE k IN (SELECT k FROM c)
SETTINGS enable_materialized_cte = 1, parallel_replicas_local_plan = 0;

SELECT * FROM
(
    SELECT 'count', count(), sum(k) FROM (SELECT k FROM t_in WHERE k IN (SELECT k FROM t_in2 WHERE k % 7 = 0))
    UNION ALL
    SELECT 'join', count(), sum(a.k) FROM (SELECT * FROM t_in WHERE k IN (SELECT k FROM t_in2 WHERE k < 1000)) AS a JOIN t_in2 USING k
    UNION ALL
    SELECT 'outer and subquery', count(), sum(k) FROM (SELECT k FROM t_in WHERE k IN (SELECT k FROM t_in2 WHERE k % 7 = 0))
    WHERE k IN (SELECT k FROM t_in2 WHERE k % 3 = 0)
)
ORDER BY 1
SETTINGS parallel_replicas_local_plan = 1;

DROP VIEW v_in;
DROP TABLE t_in;
DROP TABLE t_in2;
