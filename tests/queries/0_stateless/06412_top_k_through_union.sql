-- `ORDER BY ... LIMIT n` above `UNION ALL` is pushed into every branch which is not read in order.

DROP TABLE IF EXISTS t_topk_union_a;
DROP TABLE IF EXISTS t_topk_union_b;
DROP TABLE IF EXISTS t_topk_union_c;

CREATE TABLE t_topk_union_a (k UInt64, s String) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE t_topk_union_b (k UInt64, s String) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE t_topk_union_c (k UInt64, s String) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_topk_union_a SELECT number, toString(number) FROM numbers(1000);
INSERT INTO t_topk_union_b SELECT number * 3, toString(number) FROM numbers(1000);
INSERT INTO t_topk_union_c SELECT number * 2, toString(number) FROM numbers(1000);

SET enable_analyzer = 1;
SET enable_parallel_replicas = 0;
SET query_plan_optimize_lazy_materialization = 1;
SET query_plan_max_limit_for_lazy_materialization = 10;

-- Each branch sorts by itself, returns n rows and reads `s` lazily.
SELECT step FROM
(
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]+', '') AS step
    FROM (EXPLAIN SELECT k, s FROM (SELECT k, s FROM t_topk_union_a WHERE k % 2 = 0 UNION ALL SELECT k, s FROM t_topk_union_b WHERE k % 5 = 0)
        ORDER BY k DESC LIMIT 3 OFFSET 2)
)
WHERE step IN ('Limit', 'Limit (preliminary LIMIT)', 'Sorting (Sorting for ORDER BY)', 'Union', 'LazilyReadFromMergeTree');

SELECT k, s FROM (SELECT k, s FROM t_topk_union_a WHERE k % 2 = 0 UNION ALL SELECT k, s FROM t_topk_union_b WHERE k % 5 = 0)
ORDER BY k DESC LIMIT 3 OFFSET 2;
SELECT k, s FROM (SELECT k, s FROM t_topk_union_a WHERE k % 2 = 0 UNION ALL SELECT k, s FROM t_topk_union_b WHERE k % 5 = 0)
ORDER BY k DESC LIMIT 3 OFFSET 2 SETTINGS query_plan_top_k_through_union = 0;

-- The same table in three branches, one of them with a limit of its own.
SELECT k, s FROM
(
    SELECT k, s FROM t_topk_union_a WHERE k > 500
    UNION ALL SELECT k, s FROM t_topk_union_a WHERE k % 7 = 0
    UNION ALL (SELECT k, s FROM t_topk_union_a ORDER BY k DESC LIMIT 2)
)
ORDER BY k, s LIMIT 4;

-- `WITH TIES` is not pushed.
SELECT count() FROM
(
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]+', '') AS step
    FROM (EXPLAIN SELECT k FROM (SELECT k FROM t_topk_union_a UNION ALL SELECT k FROM t_topk_union_b) ORDER BY k LIMIT 3 WITH TIES)
)
WHERE step LIKE 'Sorting%';
SELECT k FROM (SELECT k FROM t_topk_union_a UNION ALL SELECT k FROM t_topk_union_b) ORDER BY k LIMIT 3 WITH TIES;

-- Branches read in order are not pushed: their merge skips the rows of a branch past the top-n of the others.
SELECT count() FROM
(
    SELECT replaceRegexpOne(explain, '^[^A-Za-z]+', '') AS step
    FROM (EXPLAIN SELECT k FROM (SELECT k FROM t_topk_union_c UNION ALL SELECT k FROM t_topk_union_c WHERE k > 1000) ORDER BY k LIMIT 3
        SETTINGS optimize_read_in_order = 1)
)
WHERE step LIKE 'Sorting%';
SELECT k FROM (SELECT k FROM t_topk_union_c UNION ALL SELECT k FROM t_topk_union_c WHERE k > 1000) ORDER BY k LIMIT 3;

-- With plan-based parallel replicas the union ships as one fragment, with the top-N of each branch in it.
SET parallel_replicas_for_non_replicated_merge_tree = 1, max_parallel_replicas = 3, parallel_replicas_plan_based = 1,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost', automatic_parallel_replicas_mode = 0;
SELECT countIf(explain LIKE '%ReadFromParallelReplicas%') FROM
(
    EXPLAIN SELECT k, s FROM (SELECT k, s FROM t_topk_union_a WHERE k % 2 = 0 UNION ALL SELECT k, s FROM t_topk_union_b WHERE k % 5 = 0)
    ORDER BY k DESC LIMIT 3 OFFSET 2 SETTINGS enable_parallel_replicas = 1
);
SELECT k, s FROM (SELECT k, s FROM t_topk_union_a WHERE k % 2 = 0 UNION ALL SELECT k, s FROM t_topk_union_b WHERE k % 5 = 0)
ORDER BY k DESC LIMIT 3 OFFSET 2 SETTINGS enable_parallel_replicas = 1;

-- A top-N of a branch which the top-N above does not restore, with a larger limit, is a fragment of its own.
SELECT countIf(explain LIKE '%ReadFromParallelReplicas%') FROM
(
    EXPLAIN SELECT k FROM ((SELECT k FROM t_topk_union_a ORDER BY k LIMIT 3) UNION ALL (SELECT k FROM t_topk_union_b ORDER BY k LIMIT 3))
    ORDER BY k LIMIT 5 SETTINGS enable_parallel_replicas = 1
);
SELECT k FROM ((SELECT k FROM t_topk_union_a ORDER BY k LIMIT 3) UNION ALL (SELECT k FROM t_topk_union_b ORDER BY k LIMIT 3))
ORDER BY k LIMIT 5 SETTINGS enable_parallel_replicas = 1;

DROP TABLE t_topk_union_a;
DROP TABLE t_topk_union_b;
DROP TABLE t_topk_union_c;
