-- Every query level has its own column names, so the same short name can mean another column one level deeper.
-- The substitution of the correlated columns by equal columns of the subquery must not mix them up.

SET allow_correlated_subqueries = 1;
SET correlated_subqueries_substitute_equivalent_expressions = 1;

CREATE TABLE t1 (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE t2 (v UInt64, w UInt64) ENGINE = MergeTree ORDER BY v;
CREATE TABLE t3 (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE t4 (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE t5 (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t1 VALUES (1, 10), (2, 20);
INSERT INTO t2 VALUES (1, 10), (1, 12), (2, 20), (2, 2);
INSERT INTO t3 VALUES (1, 11), (2, 20);
INSERT INTO t4 VALUES (1, 2), (2, 1);
INSERT INTO t5 VALUES (1, 10), (3, 0);

SELECT '-- two names are swapped: scalar subquery';
SELECT t.k, (SELECT (sum(q.a), sum(q.b)) FROM (SELECT s.b AS a, s.a AS b FROM (SELECT w AS b, v AS a FROM t2 WHERE v = t.k) AS s) AS q) AS r
FROM t1 AS t ORDER BY t.k;

SELECT '-- two names are swapped: EXISTS';
SELECT t.k FROM t1 AS t
WHERE EXISTS (SELECT 1 FROM (SELECT s.b AS a, s.a AS b FROM (SELECT w AS b, v AS a FROM t2 WHERE v = t.k) AS s) AS q WHERE q.a > 5 AND q.b < 5)
ORDER BY t.k;

SELECT '-- two names are swapped: LATERAL';
SELECT t.k, q.a, q.b FROM t1 AS t
INNER JOIN LATERAL (SELECT s.b AS a, s.a AS b FROM (SELECT w AS b, v AS a FROM t2 WHERE v = t.k) AS s) AS q ON 1
ORDER BY ALL SETTINGS allow_experimental_lateral_join = 1;

SELECT '-- two names are swapped: in the branches of UNION ALL';
SELECT t.k, (SELECT (sum(q.a), sum(q.b)) FROM (
    SELECT s.b AS a, s.a AS b FROM (SELECT w AS b, v AS a FROM t2 WHERE v = t.k) AS s
    UNION ALL SELECT s.b AS a, s.a AS b FROM (SELECT w AS b, v AS a FROM t2 WHERE v = t.k) AS s) AS q) AS r
FROM t1 AS t ORDER BY t.k;

SELECT '-- two names are swapped: above UNION ALL';
SELECT t.k, (SELECT count() FROM (SELECT u.b AS a, u.a AS b FROM (
    SELECT w AS b, v AS a FROM t2 WHERE v + 0 = t.k
    UNION ALL SELECT w AS b, v AS a FROM t2 WHERE v + 0 = t.k) AS u) AS q WHERE q.a = t.v AND q.b = t.k) AS r
FROM t1 AS t ORDER BY t.k;

SELECT '-- an aggregate has the name of its argument: EXISTS and NOT EXISTS';
SELECT t.k FROM t1 AS t
WHERE EXISTS (SELECT 1 FROM (SELECT max(s.w) AS w FROM (SELECT w FROM t2 WHERE v = t.k) AS s) AS q WHERE q.w = t.v)
ORDER BY t.k;
SELECT t.k FROM t1 AS t
WHERE NOT EXISTS (SELECT 1 FROM (SELECT max(s.w) AS w FROM (SELECT w FROM t2 WHERE v = t.k) AS s) AS q WHERE q.w = t.v)
ORDER BY t.k;

SELECT '-- an aggregate and a key exchange their names';
SELECT t.k FROM t1 AS t
WHERE EXISTS (SELECT 1 FROM (SELECT s.v AS w, max(s.w) AS v FROM (SELECT v, w FROM t2 WHERE v = t.k) AS s GROUP BY s.v) AS q WHERE q.v = t.v)
ORDER BY t.k;

SELECT '-- count() without an alias at two levels';
SELECT t.k, (SELECT count() FROM (
    SELECT count(), max(s.`count()`) AS m FROM (SELECT count() FROM t2 WHERE v = t.k GROUP BY w) AS s GROUP BY s.`count()`) AS q
    WHERE q.`count()` = t.v AND q.m = 1) AS r
FROM t4 AS t ORDER BY t.k;

SELECT '-- an expression has the name of its argument';
SELECT t.k FROM t3 AS t
WHERE EXISTS (SELECT 1 FROM (SELECT s.w + 1 AS w FROM (SELECT w FROM t2 WHERE v = t.k) AS s) AS q WHERE q.w = t.v)
ORDER BY t.k;

SELECT '-- an expression has the name of its argument: above UNION ALL';
SELECT t.k, (SELECT count() FROM (
    SELECT u.w + 1 AS w FROM (SELECT w FROM t2 WHERE v = t.k UNION ALL SELECT w FROM t2 WHERE v = t.k) AS u) AS q WHERE q.w = t.v) AS r
FROM t3 AS t ORDER BY t.k;

-- `intDiv` must not run for the row of t5 with v = 0, which matches no outer row.
SELECT '-- an equality above UNION ALL, GROUP BY in the branches';
SELECT t.k, (SELECT sum(u.c) FROM (
    SELECT v, sum(intDiv(100, v)) AS c FROM t5 WHERE k = t.k GROUP BY v
    UNION ALL SELECT v, sum(intDiv(100, v)) AS c FROM t5 WHERE k = t.k GROUP BY v) AS u WHERE u.v = t.v) AS r
FROM t1 AS t ORDER BY t.k SETTINGS enable_join_runtime_filters = 0;

SELECT '-- an equality above UNION ALL, UNION ALL in the branches';
SELECT t.k, (SELECT sum(u.c) FROM (
    SELECT * FROM (SELECT v, intDiv(100, v) AS c FROM t5 WHERE k = t.k UNION ALL SELECT v, intDiv(100, v) AS c FROM t5 WHERE k = t.k)
    UNION ALL
    SELECT * FROM (SELECT v, intDiv(100, v) AS c FROM t5 WHERE k = t.k UNION ALL SELECT v, intDiv(100, v) AS c FROM t5 WHERE k = t.k)
    ) AS u WHERE u.v = t.v) AS r
FROM t1 AS t ORDER BY t.k SETTINGS enable_join_runtime_filters = 0;

-- The plans below have no JOIN with the outer values (`ReadFromCommonBuffer`): a column that is only renamed is still found.
SET explain_query_plan_default = 'legacy';
SET enable_parallel_replicas = 0;
SET correlated_subqueries_use_in_memory_buffer = 1;
SET correlated_subqueries_default_join_kind = 'right';
SET query_plan_optimize_join_order_randomize = 0;
SET query_plan_join_swap_table = 0;

SELECT '-- plan: the same name at all levels';
SELECT countIf(explain LIKE '%ReadFromCommonBuffer%') FROM (EXPLAIN PLAN actions = 1
    SELECT t.k FROM t1 AS t
    WHERE EXISTS (SELECT 1 FROM (SELECT s.w AS w, s.v AS v FROM (SELECT w, v FROM t2 WHERE v = t.k) AS s) AS q WHERE q.w = t.v));

SELECT '-- plan: two names are swapped';
SELECT countIf(explain LIKE '%ReadFromCommonBuffer%') FROM (EXPLAIN PLAN actions = 1
    SELECT t.k FROM t1 AS t
    WHERE EXISTS (SELECT 1 FROM (SELECT s.b AS a, s.a AS b FROM (SELECT w AS b, v AS a FROM t2) AS s) AS q WHERE q.a = t.v AND q.b = t.k));

DROP TABLE t1, t2, t3, t4, t5;
