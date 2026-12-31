-- Lazy materialization over joins goes through a sort and a limit with ties below a join: the outer LIMIT bounds the rows.
-- Each query is followed by the number of lazy reads in its plan.

SET query_plan_optimize_lazy_materialization = 1, query_plan_lazy_materialization_for_join = 1, query_plan_max_limit_for_lazy_materialization = 100;
-- Pinned so that the joins keep the order they are written in.
SET enable_join_runtime_filters = 0, query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 0, enable_parallel_replicas = 0, query_plan_top_k_through_join = 0;

DROP TABLE IF EXISTS l;
DROP TABLE IF EXISTS r;

CREATE TABLE l (heavy String, k UInt64, a UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 64;
CREATE TABLE r (rheavy String, k UInt64, b UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 64;

INSERT INTO l SELECT concat('l', toString(number)), number, number % 7 FROM numbers(1000);
INSERT INTO r SELECT concat('r', toString(number)), number % 50, number FROM numbers(200);

-- A limit with ties below the left side. Nothing above it reads its sort key.
SELECT l.heavy, r.rheavy FROM (SELECT * FROM l ORDER BY a DESC LIMIT 5 WITH TIES) AS l LEFT JOIN r ON r.k = l.k ORDER BY l.k DESC, r.b LIMIT 5;
SELECT countIf(explain LIKE '%LazilyReadFromMergeTree%') FROM (EXPLAIN SELECT l.heavy, r.rheavy FROM (SELECT * FROM l ORDER BY a DESC LIMIT 5 WITH TIES) AS l LEFT JOIN r ON r.k = l.k ORDER BY l.k DESC, r.b LIMIT 5);

-- A plain limit over a join stays a source and keeps its lazy reads below the outer ones.
SELECT j.k, j.heavy, j.rheavy, t.rheavy FROM (SELECT l.k AS k, l.heavy AS heavy, r.rheavy AS rheavy, r.b AS b FROM l INNER JOIN r ON r.k = l.k ORDER BY l.k, r.b LIMIT 20) AS j LEFT JOIN (SELECT * FROM r ORDER BY k LIMIT 3 WITH TIES) AS t ON t.b = j.b ORDER BY j.k, j.b, t.b LIMIT 5;
SELECT countIf(explain LIKE '%LazilyReadFromMergeTree%') FROM (EXPLAIN SELECT j.k, j.heavy, j.rheavy, t.rheavy FROM (SELECT l.k AS k, l.heavy AS heavy, r.rheavy AS rheavy, r.b AS b FROM l INNER JOIN r ON r.k = l.k ORDER BY l.k, r.b LIMIT 20) AS j LEFT JOIN (SELECT * FROM r ORDER BY k LIMIT 3 WITH TIES) AS t ON t.b = j.b ORDER BY j.k, j.b, t.b LIMIT 5);

DROP TABLE l;
DROP TABLE r;
