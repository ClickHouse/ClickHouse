-- Tags: no-parallel-replicas
-- no-parallel-replicas: a JOIN on a MATERIALIZED CTE over-counts under parallel replicas, a separate defect

-- The IN set that query_plan_convert_join_to_in makes from a right side reading a MATERIALIZED CTE
-- was built for index analysis before the CTE was materialized.

SET enable_materialized_cte = 1;
SET query_plan_convert_join_to_in = 1;
SET join_algorithm = 'hash';
SET use_index_for_in_with_subqueries = 1;

DROP TABLE IF EXISTS t_join_to_in_cte;
DROP TABLE IF EXISTS t_join_to_in_cte_bf;
DROP TABLE IF EXISTS t_join_to_in_cte_2;
DROP TABLE IF EXISTS t_join_to_in_cte_3;
DROP TABLE IF EXISTS t_join_to_in_cte_4;

CREATE TABLE t_join_to_in_cte (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_join_to_in_cte SELECT number FROM numbers(10000);

-- Primary key analysis.
WITH s AS MATERIALIZED (SELECT number AS k FROM numbers(10))
SELECT count() FROM t_join_to_in_cte AS a INNER JOIN s ON a.k = s.k WHERE a.k IN (SELECT k FROM s);

-- The rewrite is kept.
SELECT count() > 0 FROM (
    EXPLAIN WITH s AS MATERIALIZED (SELECT number AS k FROM numbers(10))
    SELECT count() FROM t_join_to_in_cte AS a INNER JOIN s ON a.k = s.k WHERE a.k IN (SELECT k FROM s)
) WHERE explain ILIKE '%Calculate join left keys%';

-- The CTE is read only by joins.
WITH s AS MATERIALIZED (SELECT number AS k FROM numbers(10))
SELECT count() FROM t_join_to_in_cte AS a INNER JOIN s ON a.k = s.k INNER JOIN s AS s2 ON a.k = s2.k;

-- The CTE is read by an IN subquery of the right side.
WITH s AS MATERIALIZED (SELECT number AS k FROM numbers(10))
SELECT count() FROM t_join_to_in_cte AS a
INNER JOIN (SELECT number AS k FROM numbers(100) WHERE number IN (SELECT k FROM s)) AS r ON a.k = r.k
WHERE a.k IN (SELECT k FROM s);

-- The joined CTE reads another CTE.
WITH
    s0 AS MATERIALIZED (SELECT number AS k FROM numbers(10)),
    s1 AS MATERIALIZED (SELECT k FROM s0 WHERE k < 5 UNION ALL SELECT k FROM s0 WHERE k >= 5)
SELECT count() FROM t_join_to_in_cte AS a INNER JOIN s1 ON a.k = s1.k INNER JOIN s1 AS s1b ON a.k = s1b.k;

-- The join is in the definition of another CTE.
WITH
    s0 AS MATERIALIZED (SELECT number AS k FROM numbers(10)),
    s AS MATERIALIZED (SELECT count() AS c FROM t_join_to_in_cte AS a INNER JOIN s0 ON a.k = s0.k WHERE a.k IN (SELECT k FROM s0))
SELECT * FROM s UNION ALL SELECT * FROM s;

-- Skip index analysis of a Merge table child.
CREATE TABLE t_join_to_in_cte_bf (k UInt64, INDEX bf k TYPE bloom_filter GRANULARITY 1) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 128;
INSERT INTO t_join_to_in_cte_bf SELECT number FROM numbers(10000);

WITH s AS MATERIALIZED (SELECT number AS k FROM numbers(10))
SELECT count() FROM merge(currentDatabase(), '^t_join_to_in_cte_bf$') AS a INNER JOIN s ON a.k = s.k WHERE a.k IN (SELECT k FROM s);

-- A Merge table on the right side, filtered by a set reading the CTE.
CREATE TABLE t_join_to_in_cte_2 (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_join_to_in_cte_2 SELECT number, number FROM numbers(1000);

WITH s AS MATERIALIZED (SELECT number AS k FROM numbers(10))
SELECT count() FROM t_join_to_in_cte AS a
INNER JOIN (SELECT * FROM merge(currentDatabase(), '^t_join_to_in_cte_2$') WHERE v IN (SELECT k FROM s)) AS r ON a.k = r.k
WHERE a.k IN (SELECT k FROM s)
SETTINGS optimize_move_to_prewhere = 0;

-- A remote read on the right side, filtered by a set reading the CTE.
WITH s AS MATERIALIZED (SELECT number AS k FROM numbers(10))
SELECT count() FROM t_join_to_in_cte AS a
INNER JOIN (SELECT k FROM remote('127.0.0.2', currentDatabase(), t_join_to_in_cte_2) WHERE v IN (SELECT k FROM s)) AS r ON a.k = r.k
WHERE a.k IN (SELECT k FROM s);

-- The rewrite is kept.
SELECT count() > 0 FROM (
    EXPLAIN WITH s AS MATERIALIZED (SELECT number AS k FROM numbers(10))
    SELECT count() FROM t_join_to_in_cte AS a
    INNER JOIN (SELECT k FROM remote('127.0.0.2', currentDatabase(), t_join_to_in_cte_2) WHERE v IN (SELECT k FROM s)) AS r ON a.k = r.k
    WHERE a.k IN (SELECT k FROM s)
) WHERE explain ILIKE '%Calculate join left keys%';

-- Parallel replicas without a local plan on the right side.
WITH s AS MATERIALIZED (SELECT number AS k FROM numbers(10))
SELECT count() FROM merge(currentDatabase(), '^t_join_to_in_cte_bf$') AS a
INNER JOIN (SELECT k FROM t_join_to_in_cte_2 WHERE v IN (SELECT k FROM s)) AS r ON a.k = r.k
WHERE a.k IN (SELECT k FROM s)
SETTINGS enable_parallel_replicas = 1, max_parallel_replicas = 3, cluster_for_parallel_replicas = 'parallel_replicas',
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_for_queries_with_multiple_tables = 1, parallel_replicas_local_plan = 0,
    automatic_parallel_replicas_mode = 0;

-- The rewrite is kept.
SELECT countIf(explain ILIKE '%Join (JOIN%') = 0 AND countIf(explain ILIKE '%ReadFromMerge%') > 0 FROM (
    EXPLAIN WITH s AS MATERIALIZED (SELECT number AS k FROM numbers(10))
    SELECT count() FROM merge(currentDatabase(), '^t_join_to_in_cte_bf$') AS a
    INNER JOIN (SELECT k FROM t_join_to_in_cte_2 WHERE v IN (SELECT k FROM s)) AS r ON a.k = r.k
    WHERE a.k IN (SELECT k FROM s)
    SETTINGS enable_parallel_replicas = 1, max_parallel_replicas = 3, cluster_for_parallel_replicas = 'parallel_replicas',
        parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_for_queries_with_multiple_tables = 1, parallel_replicas_local_plan = 0,
        automatic_parallel_replicas_mode = 0
);

-- The right side reads a set that the outer plan builds.
CREATE TABLE t_join_to_in_cte_3 (k UInt64, x UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_join_to_in_cte_3 SELECT number, number FROM numbers(1000);

-- A filter of the outer query pushed into the right side.
SELECT count() FROM t_join_to_in_cte AS a INNER JOIN t_join_to_in_cte_2 AS r ON a.k = r.k
WHERE r.v IN (SELECT number FROM numbers(50))
SETTINGS optimize_move_to_prewhere = 0;

-- The rewrite is kept.
SELECT count() > 0 FROM (
    EXPLAIN SELECT count() FROM t_join_to_in_cte AS a INNER JOIN t_join_to_in_cte_2 AS r ON a.k = r.k
    WHERE r.v IN (SELECT number FROM numbers(50))
    SETTINGS optimize_move_to_prewhere = 0, query_plan_remove_unused_columns = 1
) WHERE explain ILIKE '%Calculate join left keys%';

-- That set reads a MATERIALIZED CTE.
WITH s AS MATERIALIZED (SELECT number AS k FROM numbers(10))
SELECT count() FROM t_join_to_in_cte AS a INNER JOIN t_join_to_in_cte_2 AS r ON a.k = r.k
WHERE r.v IN (SELECT k FROM s)
SETTINGS optimize_move_to_prewhere = 0;

-- A shard of a serialized plan builds all its sets at the root.
WITH s AS MATERIALIZED (SELECT number AS k FROM numbers(10))
SELECT count() FROM remote('127.0.0.1', currentDatabase(), t_join_to_in_cte) AS a
INNER JOIN (SELECT k FROM remote('127.0.0.2', currentDatabase(), t_join_to_in_cte_2) WHERE v IN (SELECT k FROM s)) AS r ON a.k = r.k
WHERE a.k IN (SELECT DISTINCT k FROM s)
SETTINGS serialize_query_plan = 1, prefer_localhost_replica = 0;

-- A join of the right side is rewritten too.
SELECT count() FROM remote('127.0.0.1', currentDatabase(), t_join_to_in_cte) AS a
INNER JOIN (
    SELECT b.k AS k FROM t_join_to_in_cte_3 AS b
    INNER JOIN (SELECT k FROM remote('127.0.0.2', currentDatabase(), t_join_to_in_cte_2) WHERE v IN (SELECT number FROM numbers(50))) AS c ON b.k = c.k
) AS r ON a.k = r.k
SETTINGS serialize_query_plan = 1, prefer_localhost_replica = 0, optimize_move_to_prewhere = 0;

-- The new set is built for PREWHERE.
SELECT sum(a.x) FROM t_join_to_in_cte_3 AS a INNER JOIN remote('127.0.0.2', currentDatabase(), t_join_to_in_cte_2) AS r ON a.k = r.k
WHERE r.v IN (SELECT number FROM numbers(50))
SETTINGS optimize_move_to_prewhere = 1, prefer_localhost_replica = 0, use_index_for_in_with_subqueries = 0;

-- A GLOBAL IN set is not built before a remote read attaches its table, so the join stays.
SELECT count() FROM t_join_to_in_cte AS a INNER JOIN t_join_to_in_cte_2 AS r ON a.k = r.k
WHERE r.v GLOBAL IN (SELECT number FROM numbers(50))
SETTINGS optimize_move_to_prewhere = 0;

SELECT count() = 0 FROM (
    EXPLAIN SELECT count() FROM t_join_to_in_cte AS a INNER JOIN t_join_to_in_cte_2 AS r ON a.k = r.k
    WHERE r.v GLOBAL IN (SELECT number FROM numbers(50))
    SETTINGS optimize_move_to_prewhere = 0
) WHERE explain ILIKE '%Calculate join left keys%';

-- A filter pushed into a Merge read is applied in its child plans.
SELECT count() FROM t_join_to_in_cte AS a INNER JOIN merge(currentDatabase(), '^t_join_to_in_cte_2$') AS r ON a.k = r.k
WHERE r.v IN (SELECT number FROM numbers(50))
SETTINGS optimize_move_to_prewhere = 0;

-- The primary key of the left table uses the new set, built in place.
SELECT count() > 0 FROM (
    EXPLAIN indexes = 1 SELECT count() FROM t_join_to_in_cte AS a INNER JOIN t_join_to_in_cte_2 AS r ON a.k = r.k
    WHERE r.v IN (SELECT number FROM numbers(50))
    SETTINGS optimize_move_to_prewhere = 0, query_plan_remove_unused_columns = 1
) WHERE explain ILIKE '%(k in 50-element set)%';

SELECT count() > 0 FROM (
    EXPLAIN indexes = 1 SELECT count() FROM t_join_to_in_cte AS a INNER JOIN merge(currentDatabase(), '^t_join_to_in_cte_2$') AS r ON a.k = r.k
    WHERE r.v IN (SELECT number FROM numbers(50))
    SETTINGS optimize_move_to_prewhere = 0, query_plan_remove_unused_columns = 1
) WHERE explain ILIKE '%(k in 50-element set)%';

-- A set of INTERPOLATE on the right side, in a plan received by a shard.
SELECT count() FROM remote('127.0.0.1', currentDatabase(), t_join_to_in_cte) AS a
INNER JOIN (
    SELECT q FROM (SELECT k AS p, k AS q FROM t_join_to_in_cte_3 WHERE k % 10 = 5 AND k < 100)
    ORDER BY p WITH FILL
    INTERPOLATE (q AS q + 1 + 1000 * (p IN (SELECT number FROM numbers(50))))
) AS r ON a.k = r.q
SETTINGS serialize_query_plan = 1, prefer_localhost_replica = 0, optimize_move_to_prewhere = 0;

-- The local plan of plan-based parallel replicas builds all sets above the whole fragment, in the same order.
CREATE TABLE t_join_to_in_cte_4 (n UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_join_to_in_cte_4 SELECT 7 FROM numbers(1000000);

SET optimize_move_to_prewhere = 0, enable_parallel_replicas = 1, parallel_replicas_plan_based = 1, parallel_replicas_local_plan = 1,
    max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_min_number_of_rows_per_replica = 0,
    automatic_parallel_replicas_mode = 0;

-- The outer set is built inside the fragment.
SELECT count() FROM (
    SELECT a.k FROM t_join_to_in_cte_3 AS a INNER JOIN t_join_to_in_cte_2 AS r ON a.k = r.k WHERE r.v IN (SELECT n FROM t_join_to_in_cte_4)
);

-- The outer set is built by the root of the fragment.
SELECT a.k FROM t_join_to_in_cte_3 AS a INNER JOIN t_join_to_in_cte_2 AS r ON a.k = r.k WHERE r.v IN (SELECT n FROM t_join_to_in_cte_4);

-- The rewrite is kept in the fragment sent to the replicas.
SELECT countIf(explain ILIKE '%Calculate join left keys%') > 1 FROM (
    EXPLAIN distributed = 1 SELECT a.k FROM t_join_to_in_cte_3 AS a INNER JOIN t_join_to_in_cte_2 AS r ON a.k = r.k WHERE r.v IN (SELECT n FROM t_join_to_in_cte_4)
    SETTINGS query_plan_remove_unused_columns = 1
);

DROP TABLE t_join_to_in_cte;
DROP TABLE t_join_to_in_cte_bf;
DROP TABLE t_join_to_in_cte_2;
DROP TABLE t_join_to_in_cte_3;
DROP TABLE t_join_to_in_cte_4;
