-- Lazy materialization over joins goes through a sort and a limit below a join: the outer LIMIT bounds the rows, so
-- the columns of the table below them are read lazily too, also below LIMIT WITH TIES. Every query runs with the
-- optimization on and off, and is followed by the number of lazy reads in its plan.

SET query_plan_optimize_lazy_materialization = 1;
SET query_plan_max_limit_for_lazy_materialization = 100;
-- Pinned so that the joins keep the order they are written in.
SET enable_join_runtime_filters = 0;
SET query_plan_join_swap_table = 0;
SET query_plan_optimize_join_order_limit = 0;
SET enable_parallel_replicas = 0;
SET query_plan_top_k_through_join = 0;

DROP TABLE IF EXISTS l;
DROP TABLE IF EXISTS r;

CREATE TABLE l (heavy String, k UInt64, a UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 64;
CREATE TABLE r (rheavy String, k UInt64, b UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 64;

INSERT INTO l SELECT concat('l', toString(number)), number, number % 7 FROM numbers(1000);
INSERT INTO r SELECT concat('r', toString(number)), number % 50, number FROM numbers(200);

SELECT '-- LIMIT WITH TIES below the left side';
SELECT l.k, l.heavy, r.rheavy FROM (SELECT * FROM l ORDER BY a LIMIT 5 WITH TIES) AS l LEFT JOIN r ON r.k = l.k ORDER BY l.a, l.k, r.b LIMIT 5 SETTINGS query_plan_lazy_materialization_for_join = 1;
SELECT l.k, l.heavy, r.rheavy FROM (SELECT * FROM l ORDER BY a LIMIT 5 WITH TIES) AS l LEFT JOIN r ON r.k = l.k ORDER BY l.a, l.k, r.b LIMIT 5 SETTINGS query_plan_lazy_materialization_for_join = 0;
SELECT countIf(explain LIKE '%LazilyReadFromMergeTree%') FROM (EXPLAIN SELECT l.k, l.heavy, r.rheavy FROM (SELECT * FROM l ORDER BY a LIMIT 5 WITH TIES) AS l LEFT JOIN r ON r.k = l.k ORDER BY l.a, l.k, r.b LIMIT 5);

SELECT '-- the key of the inner sort is read below it, though nothing else needs it';
SELECT l.heavy, r.rheavy FROM (SELECT * FROM l ORDER BY a DESC LIMIT 5 WITH TIES) AS l LEFT JOIN r ON r.k = l.k ORDER BY l.k DESC, r.b LIMIT 5 SETTINGS query_plan_lazy_materialization_for_join = 1;
SELECT l.heavy, r.rheavy FROM (SELECT * FROM l ORDER BY a DESC LIMIT 5 WITH TIES) AS l LEFT JOIN r ON r.k = l.k ORDER BY l.k DESC, r.b LIMIT 5 SETTINGS query_plan_lazy_materialization_for_join = 0;
SELECT countIf(explain LIKE '%LazilyReadFromMergeTree%') FROM (EXPLAIN SELECT l.heavy, r.rheavy FROM (SELECT * FROM l ORDER BY a DESC LIMIT 5 WITH TIES) AS l LEFT JOIN r ON r.k = l.k ORDER BY l.k DESC, r.b LIMIT 5);

SELECT '-- LIMIT WITH TIES and OFFSET below the right side';
SELECT l.k, l.heavy, r.rheavy FROM l LEFT JOIN (SELECT * FROM r ORDER BY k LIMIT 8 OFFSET 4 WITH TIES) AS r ON r.k = l.k ORDER BY r.b DESC NULLS LAST, l.k LIMIT 5 SETTINGS query_plan_lazy_materialization_for_join = 1;
SELECT l.k, l.heavy, r.rheavy FROM l LEFT JOIN (SELECT * FROM r ORDER BY k LIMIT 8 OFFSET 4 WITH TIES) AS r ON r.k = l.k ORDER BY r.b DESC NULLS LAST, l.k LIMIT 5 SETTINGS query_plan_lazy_materialization_for_join = 0;
SELECT countIf(explain LIKE '%LazilyReadFromMergeTree%') FROM (EXPLAIN SELECT l.k, l.heavy, r.rheavy FROM l LEFT JOIN (SELECT * FROM r ORDER BY k LIMIT 8 OFFSET 4 WITH TIES) AS r ON r.k = l.k ORDER BY r.b DESC NULLS LAST, l.k LIMIT 5);

SELECT '-- a filter above the inner limit, two joins';
SELECT l.heavy, r.rheavy, r2.rheavy FROM (SELECT * FROM (SELECT * FROM l ORDER BY a, k LIMIT 300 WITH TIES) WHERE k % 3 = 0) AS l INNER JOIN r ON r.k = l.k LEFT JOIN r AS r2 ON r2.b = l.k ORDER BY l.k, r.b LIMIT 5 SETTINGS query_plan_lazy_materialization_for_join = 1;
SELECT l.heavy, r.rheavy, r2.rheavy FROM (SELECT * FROM (SELECT * FROM l ORDER BY a, k LIMIT 300 WITH TIES) WHERE k % 3 = 0) AS l INNER JOIN r ON r.k = l.k LEFT JOIN r AS r2 ON r2.b = l.k ORDER BY l.k, r.b LIMIT 5 SETTINGS query_plan_lazy_materialization_for_join = 0;
SELECT countIf(explain LIKE '%LazilyReadFromMergeTree%') FROM (EXPLAIN SELECT l.heavy, r.rheavy, r2.rheavy FROM (SELECT * FROM (SELECT * FROM l ORDER BY a, k LIMIT 300 WITH TIES) WHERE k % 3 = 0) AS l INNER JOIN r ON r.k = l.k LEFT JOIN r AS r2 ON r2.b = l.k ORDER BY l.k, r.b LIMIT 5);

SELECT '-- a plain limit over a join stays a source and has lazy reads of its own below the outer ones';
SELECT j.k, j.heavy, j.rheavy, t.rheavy FROM (SELECT l.k AS k, l.heavy AS heavy, r.rheavy AS rheavy, r.b AS b FROM l INNER JOIN r ON r.k = l.k ORDER BY l.k, r.b LIMIT 20) AS j LEFT JOIN (SELECT * FROM r ORDER BY k LIMIT 3 WITH TIES) AS t ON t.b = j.b ORDER BY j.k, j.b, t.b LIMIT 5 SETTINGS query_plan_lazy_materialization_for_join = 1;
SELECT j.k, j.heavy, j.rheavy, t.rheavy FROM (SELECT l.k AS k, l.heavy AS heavy, r.rheavy AS rheavy, r.b AS b FROM l INNER JOIN r ON r.k = l.k ORDER BY l.k, r.b LIMIT 20) AS j LEFT JOIN (SELECT * FROM r ORDER BY k LIMIT 3 WITH TIES) AS t ON t.b = j.b ORDER BY j.k, j.b, t.b LIMIT 5 SETTINGS query_plan_lazy_materialization_for_join = 0;
SELECT countIf(explain LIKE '%LazilyReadFromMergeTree%') FROM (EXPLAIN SELECT j.k, j.heavy, j.rheavy, t.rheavy FROM (SELECT l.k AS k, l.heavy AS heavy, r.rheavy AS rheavy, r.b AS b FROM l INNER JOIN r ON r.k = l.k ORDER BY l.k, r.b LIMIT 20) AS j LEFT JOIN (SELECT * FROM r ORDER BY k LIMIT 3 WITH TIES) AS t ON t.b = j.b ORDER BY j.k, j.b, t.b LIMIT 5);

DROP TABLE l;
DROP TABLE r;
