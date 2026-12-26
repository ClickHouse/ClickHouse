-- Tags: no-random-settings, no-random-merge-tree-settings, no-parallel-replicas

-- Conditions that the selectivity estimator cannot analyze get a default factor.
-- Several of them in one conjunction must not multiply it: otherwise a large table with a few
-- such conditions looks smaller than a small table and becomes the build side of a hash join.

SET enable_analyzer = 1;
SET use_statistics = 1;
SET materialize_statistics_on_insert = 1;
SET use_hash_table_stats_for_join_reordering = 0;
SET query_plan_join_swap_table = 'auto';
SET query_plan_optimize_join_order_limit = 10;
SET query_plan_optimize_join_order_randomize = 0;
SET enable_parallel_replicas = 0;
SET enable_join_runtime_filters = 0;

DROP TABLE IF EXISTS t1;
DROP TABLE IF EXISTS t2;

CREATE TABLE t1 (k UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE t2 (k UInt64, a Array(String), v UInt64) ENGINE = MergeTree ORDER BY k;

INSERT INTO t1 SELECT number FROM numbers(10000);
INSERT INTO t2 SELECT number, ['a', 'b', 'c'], number % 100 FROM numbers(100000);

SELECT 'one unknown condition';
SELECT countIf(explain LIKE '%Join: t2[%⋈ t1[10000]%') AS small_table_is_build_side
FROM
(
    EXPLAIN keep_logical_steps = 1
    SELECT count() FROM t1 INNER JOIN t2 ON t1.k = t2.k WHERE has(t2.a, 'a')
);

SELECT 'three unknown conditions';
SELECT countIf(explain LIKE '%Join: t2[%⋈ t1[10000]%') AS small_table_is_build_side
FROM
(
    EXPLAIN keep_logical_steps = 1
    SELECT count() FROM t1 INNER JOIN t2 ON t1.k = t2.k WHERE has(t2.a, 'a') AND hasAny(t2.a, ['b', 'x']) AND hasAll(t2.a, ['c'])
);

SELECT 'three unknown conditions are estimated as one';
SELECT uniqExact(extract(explain, 't2\\[(\\d+)\\]'))
FROM
(
    SELECT explain FROM
    (
        EXPLAIN keep_logical_steps = 1
        SELECT count() FROM t1 INNER JOIN t2 ON t1.k = t2.k WHERE has(t2.a, 'a')
    )
    WHERE explain LIKE '%Join: %'
    UNION ALL
    SELECT explain FROM
    (
        EXPLAIN keep_logical_steps = 1
        SELECT count() FROM t1 INNER JOIN t2 ON t1.k = t2.k WHERE has(t2.a, 'a') AND hasAny(t2.a, ['b', 'x']) AND hasAll(t2.a, ['c'])
    )
    WHERE explain LIKE '%Join: %'
);

SELECT 'an analyzable condition still narrows the estimate';
SELECT countIf(explain LIKE '%Join: t1[10000] ⋈ t2[%') AS filtered_table_is_build_side
FROM
(
    EXPLAIN keep_logical_steps = 1
    SELECT count() FROM t1 INNER JOIN t2 ON t1.k = t2.k WHERE has(t2.a, 'a') AND hasAny(t2.a, ['b', 'x']) AND t2.v = 5
);

SELECT count() FROM t1 INNER JOIN t2 ON t1.k = t2.k WHERE has(t2.a, 'a') AND hasAny(t2.a, ['b', 'x']) AND hasAll(t2.a, ['c']);

DROP TABLE t1;
DROP TABLE t2;
