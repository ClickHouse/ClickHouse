-- A JOIN whose broadcast side is a derived table with `IN (subquery)` must run under plan-based
-- parallel replicas instead of failing to clone a `DelayedCreatingSetsStep` holding sets.
-- https://github.com/ClickHouse/ClickHouse/issues/120451

DROP TABLE IF EXISTS t_pr_join_fact;
DROP TABLE IF EXISTS t_pr_join_dim;
DROP TABLE IF EXISTS t_pr_join_allow;

CREATE TABLE t_pr_join_fact (k Int64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE t_pr_join_dim (k Int64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE t_pr_join_allow (k Int64) ENGINE = MergeTree ORDER BY k;

INSERT INTO t_pr_join_fact SELECT number FROM numbers(20);
INSERT INTO t_pr_join_dim SELECT number FROM numbers(15);
INSERT INTO t_pr_join_allow SELECT number FROM numbers(10);

SET enable_parallel_replicas = 1;
SET parallel_replicas_for_non_replicated_merge_tree = 1;
SET max_parallel_replicas = 3;
SET cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost';
SET parallel_replicas_plan_based = 1;
SET automatic_parallel_replicas_mode = 0;
SET parallel_replicas_local_plan = 1;

SELECT count() FROM t_pr_join_fact ALL LEFT JOIN
    (SELECT k FROM t_pr_join_dim WHERE k IN (SELECT k FROM t_pr_join_allow)) AS r
    ON t_pr_join_fact.k = r.k;

SELECT countIf(r.k > 0) FROM t_pr_join_fact ALL LEFT JOIN
    (SELECT k FROM t_pr_join_dim WHERE k IN (SELECT k FROM t_pr_join_allow)) AS r
    ON t_pr_join_fact.k = r.k;

SELECT count() FROM t_pr_join_fact ALL INNER JOIN
    (SELECT k FROM t_pr_join_dim WHERE k IN (SELECT k FROM t_pr_join_allow)) AS r
    ON t_pr_join_fact.k = r.k;

SELECT count() FROM t_pr_join_fact ALL INNER JOIN
    (SELECT k FROM t_pr_join_dim WHERE k IN (SELECT k FROM t_pr_join_allow)) AS r
    ON t_pr_join_fact.k = r.k
SETTINGS query_plan_optimize_join_order_limit = 0;

-- The join is shipped with the read of the left side: the sets of the subquery are built at the root of the plan, as for
-- an `IN` of the outer query, so the `Join` step is not above the `Union` of the local plan and `ReadFromParallelReplicas`.
-- https://github.com/ClickHouse/ClickHouse/issues/141124
SELECT
    arrayExists(x -> x LIKE '%ReadFromParallelReplicas%', plan) AS read_distributed,
    arrayFirstIndex(x -> x LIKE '%──Join%', plan) > 0
        AND arrayFirstIndex(x -> x LIKE '%──Join%', plan) < arrayFirstIndex(x -> x LIKE '%──Union%', plan) AS join_local
FROM
(
    SELECT groupArray(explain) AS plan
    FROM (EXPLAIN optimize = 1, description = 0
        SELECT count() FROM t_pr_join_fact ALL LEFT JOIN
            (SELECT k FROM t_pr_join_dim WHERE k IN (SELECT k FROM t_pr_join_allow)) AS r
            ON t_pr_join_fact.k = r.k)
);

-- With the sides swapped, the distributed read is the build side of the join, and the join is shipped with it: each replica
-- builds the runtime filter from its share of the build side and applies it to the probe side of its own join.
SET query_plan_join_swap_table = 'true';
SET query_plan_optimize_join_order_limit = 10;
SET query_plan_optimize_join_order_randomize = 0;
SET enable_join_runtime_filters = 1;
SET enable_join_runtime_filters_index_analysis = 1;
SET join_runtime_filter_min_probe_rows = 0;

SELECT countIf(r.k > 0) FROM t_pr_join_fact ALL LEFT JOIN
    (SELECT k FROM t_pr_join_dim WHERE k IN (SELECT k FROM t_pr_join_allow)) AS r
    ON t_pr_join_fact.k = r.k;

SELECT
    arrayExists(x -> x LIKE '%ReadFromParallelReplicas%', plan) AS read_distributed,
    arrayFirstIndex(x -> x LIKE '%──BuildRuntimeFilter%', plan) > 0
        AND arrayFirstIndex(x -> x LIKE '%──BuildRuntimeFilter%', plan) < arrayFirstIndex(x -> x LIKE '%──Union%', plan) AS filter_local
FROM
(
    SELECT groupArray(explain) AS plan
    FROM (EXPLAIN optimize = 1, description = 0
        SELECT countIf(r.k > 0) FROM t_pr_join_fact ALL LEFT JOIN
            (SELECT k FROM t_pr_join_dim WHERE k IN (SELECT k FROM t_pr_join_allow)) AS r
            ON t_pr_join_fact.k = r.k)
);

DROP TABLE t_pr_join_fact;
DROP TABLE t_pr_join_dim;
DROP TABLE t_pr_join_allow;
