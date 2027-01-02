-- Guards of the `JOIN` -> `IN` rewrite of `query_plan_convert_join_to_in` (src/Core/Settings.cpp:
-- "Allow to convert `JOIN` to subquery with `IN` if output columns tied to only left table").
-- Every shape below prints the rows it returns and then 1 when the plan was rewritten, 0 when a
-- guard kept the `JOIN`: the rewrite turns the right input into a set and filters the left one by
-- `<key> IN subquery<N>`, so the presence of that filter in EXPLAIN answers the question without
-- naming any other plan detail.
-- Each right side has unique join keys, so the rewrite can never change the returned rows.

SET query_plan_convert_join_to_in = 1; -- the trigger, default 0
SET join_algorithm = 'hash';           -- the rewrite only runs when the hash algorithm is enabled
SET allow_correlated_subqueries = 1;   -- the correlated shape at the end needs decorrelation
-- The test runner randomizes the next three, and each of them can move a join key to the other
-- side of its predicate, which is exactly what these shapes distinguish.
SET query_plan_join_swap_table = 'auto';
SET query_plan_optimize_join_order_randomize = 0;
SET enable_join_transitive_predicates = 1;

DROP TABLE IF EXISTS t1_06582;
DROP TABLE IF EXISTS t2_06582;

CREATE TABLE t1_06582 (a UInt32, b UInt32, c UInt32) ENGINE = Memory;
CREATE TABLE t2_06582 (a UInt32, d UInt32) ENGINE = Memory;

INSERT INTO t1_06582 VALUES (1, 1, 1), (2, 2, 3), (3, 3, 3), (5, 5, 5), (7, 4, 4), (9, 1, 2);
INSERT INTO t2_06582 VALUES (1, 99), (2, 20), (3, 30), (5, 50), (7, 70);

SELECT '-- one key, left operand from the left table: converts';
SELECT l.a FROM t1_06582 AS l INNER JOIN t2_06582 AS r ON l.a = r.a ORDER BY l.a;
SELECT countIf(explain ILIKE '%IN subquery%') > 0
FROM (EXPLAIN SELECT l.a FROM t1_06582 AS l INNER JOIN t2_06582 AS r ON l.a = r.a);

SELECT '-- the same key written the other way round: converts to the same rows';
SELECT l.a FROM t1_06582 AS l INNER JOIN t2_06582 AS r ON r.a = l.a ORDER BY l.a;
SELECT countIf(explain ILIKE '%IN subquery%') > 0
FROM (EXPLAIN SELECT l.a FROM t1_06582 AS l INNER JOIN t2_06582 AS r ON r.a = l.a);

SELECT '-- an equality with both operands from the left table keeps the JOIN';
SELECT l.a FROM t1_06582 AS l INNER JOIN t2_06582 AS r ON l.b = l.c AND l.a = r.a
ORDER BY l.a SETTINGS query_plan_split_filter = 0;
SELECT countIf(explain ILIKE '%IN subquery%') > 0
FROM (EXPLAIN SELECT l.a FROM t1_06582 AS l INNER JOIN t2_06582 AS r ON l.b = l.c AND l.a = r.a
      SETTINGS query_plan_split_filter = 0);

SELECT '-- the same shape, with b = c lifted out of the ON clause: converts';
SELECT l.a FROM t1_06582 AS l INNER JOIN t2_06582 AS r ON l.b = l.c AND l.a = r.a ORDER BY l.a;
SELECT countIf(explain ILIKE '%IN subquery%') > 0
FROM (EXPLAIN SELECT l.a FROM t1_06582 AS l INNER JOIN t2_06582 AS r ON l.b = l.c AND l.a = r.a);

SELECT '-- a set operation keeps the JOIN, an IN filter would not remove the duplicates';
SELECT a FROM (SELECT a FROM t1_06582 INTERSECT DISTINCT SELECT a FROM t2_06582) ORDER BY a;
SELECT countIf(explain ILIKE '%IN subquery%') > 0
FROM (EXPLAIN SELECT a FROM t1_06582 INTERSECT DISTINCT SELECT a FROM t2_06582);
SELECT a FROM (SELECT a FROM t1_06582 EXCEPT DISTINCT SELECT a FROM t2_06582) ORDER BY a;
SELECT countIf(explain ILIKE '%IN subquery%') > 0
FROM (EXPLAIN SELECT a FROM t1_06582 EXCEPT DISTINCT SELECT a FROM t2_06582);

SELECT '-- a common subplan under the right input keeps the JOIN';
SELECT l.a FROM t1_06582 AS l
INNER JOIN (SELECT x.a AS a FROM t2_06582 AS x
            WHERE x.d = (SELECT max(y.b) * 10 FROM t1_06582 AS y WHERE y.a = x.a)) AS r ON l.a = r.a
ORDER BY l.a SETTINGS correlated_subqueries_substitute_equivalent_expressions = 0;
SELECT countIf(explain ILIKE '%IN subquery%') > 0
FROM (EXPLAIN SELECT l.a FROM t1_06582 AS l
      INNER JOIN (SELECT x.a AS a FROM t2_06582 AS x
                  WHERE x.d = (SELECT max(y.b) * 10 FROM t1_06582 AS y WHERE y.a = x.a)) AS r
      ON l.a = r.a SETTINGS correlated_subqueries_substitute_equivalent_expressions = 0);

SELECT '-- the same correlated shape without the common subplan: converts to the same rows';
SELECT l.a FROM t1_06582 AS l
INNER JOIN (SELECT x.a AS a FROM t2_06582 AS x
            WHERE x.d = (SELECT max(y.b) * 10 FROM t1_06582 AS y WHERE y.a = x.a)) AS r ON l.a = r.a
ORDER BY l.a;
SELECT countIf(explain ILIKE '%IN subquery%') > 0
FROM (EXPLAIN SELECT l.a FROM t1_06582 AS l
      INNER JOIN (SELECT x.a AS a FROM t2_06582 AS x
                  WHERE x.d = (SELECT max(y.b) * 10 FROM t1_06582 AS y WHERE y.a = x.a)) AS r
      ON l.a = r.a);

DROP TABLE t1_06582;
DROP TABLE t2_06582;
