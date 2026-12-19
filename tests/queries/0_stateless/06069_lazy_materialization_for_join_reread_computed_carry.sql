-- Lazy materialization over joins: a column of a side the join can leave unmatched is read lazily a second time, while an
-- expression below the join computes a value from it that crosses the LIMIT without being an output of that expression.
-- Each query is compared with lazy materialization over joins off.

SET query_plan_optimize_lazy_materialization = 1;
SET query_plan_lazy_materialization_for_join = 1;
SET query_plan_max_limit_for_lazy_materialization = 10;
-- Pinned so that both sides of a join are read directly, and the join keeps the order it is written in.
SET enable_join_runtime_filters = 0;
SET query_plan_join_swap_table = 0;
SET query_plan_optimize_join_order_limit = 0;
SET join_algorithm = 'hash';
SET enable_parallel_replicas = 0;

DROP TABLE IF EXISTS la;
DROP TABLE IF EXISTS lb;
DROP TABLE IF EXISTS la2;
DROP TABLE IF EXISTS lb2;
DROP TABLE IF EXISTS lc;

CREATE TABLE la (id Int32, k Int32, v1 Nullable(Int64), v2 Int32) ENGINE = MergeTree ORDER BY (k, id);
CREATE TABLE lb (id Int32, k Int32) ENGINE = MergeTree ORDER BY (k, id);
INSERT INTO la SELECT number, number % 5, number, number FROM numbers(10);
-- Keys 5 and 6 have no match in `la`.
INSERT INTO lb SELECT number, number % 7 FROM numbers(14);

CREATE TABLE la2 (k Int32, v1 Nullable(Int64), v2 Int32, acol Int64 ALIAS coalesce(v1, 0) + v2) ENGINE = MergeTree ORDER BY k;
CREATE TABLE lb2 (k Int32) ENGINE = MergeTree ORDER BY k;
INSERT INTO la2 (k, v1, v2) SELECT number % 5, number, number FROM numbers(10);
INSERT INTO lb2 SELECT number % 7 FROM numbers(14);

CREATE TABLE lc (k Int32, a String) ENGINE = MergeTree ORDER BY k;
INSERT INTO lc SELECT number, toString(number * 10) FROM numbers(5);

SELECT '-- RIGHT JOIN, a subquery computing the value';
SELECT a.id, a.k, a.v1, a.x, b.id FROM (SELECT id, k, v1, coalesce(v1, 0) + v2 AS x FROM la) AS a
RIGHT JOIN lb AS b ON a.k = b.k ORDER BY a.k, a.id, b.id LIMIT 10;
SELECT a.id, a.k, a.v1, a.x, b.id FROM (SELECT id, k, v1, coalesce(v1, 0) + v2 AS x FROM la) AS a
RIGHT JOIN lb AS b ON a.k = b.k ORDER BY a.k, a.id, b.id LIMIT 10
SETTINGS query_plan_lazy_materialization_for_join = 0;

SELECT '-- FULL JOIN, a subquery computing the value';
SELECT a.id, a.k, a.v1, a.x, b.id FROM (SELECT id, k, v1, coalesce(v1, 0) + v2 AS x FROM la) AS a
FULL JOIN lb AS b ON a.k = b.k ORDER BY a.k, a.id, b.id LIMIT 10;
SELECT a.id, a.k, a.v1, a.x, b.id FROM (SELECT id, k, v1, coalesce(v1, 0) + v2 AS x FROM la) AS a
FULL JOIN lb AS b ON a.k = b.k ORDER BY a.k, a.id, b.id LIMIT 10
SETTINGS query_plan_lazy_materialization_for_join = 0;

SELECT '-- RIGHT JOIN, an ALIAS column';
SELECT a.k, a.v1, a.acol, b.k FROM la2 AS a RIGHT JOIN lb2 AS b ON a.k = b.k ORDER BY a.k, a.v2, b.k LIMIT 10;
SELECT a.k, a.v1, a.acol, b.k FROM la2 AS a RIGHT JOIN lb2 AS b ON a.k = b.k ORDER BY a.k, a.v2, b.k LIMIT 10
SETTINGS query_plan_lazy_materialization_for_join = 0;

SELECT '-- FULL JOIN, an ALIAS column';
SELECT a.k, a.v1, a.acol, b.k FROM la2 AS a FULL JOIN lb2 AS b ON a.k = b.k ORDER BY a.k, a.v2, b.k LIMIT 10;
SELECT a.k, a.v1, a.acol, b.k FROM la2 AS a FULL JOIN lb2 AS b ON a.k = b.k ORDER BY a.k, a.v2, b.k LIMIT 10
SETTINGS query_plan_lazy_materialization_for_join = 0;

SELECT '-- LEFT JOIN, a subquery computing the value on the right side';
SELECT b.id, b.k, c.a, c.res FROM lb AS b LEFT JOIN (SELECT k, a, toInt64(a) + 1 AS res FROM lc) AS c ON b.k = c.k
ORDER BY b.k DESC, b.id LIMIT 10;
SELECT b.id, b.k, c.a, c.res FROM lb AS b LEFT JOIN (SELECT k, a, toInt64(a) + 1 AS res FROM lc) AS c ON b.k = c.k
ORDER BY b.k DESC, b.id LIMIT 10
SETTINGS query_plan_lazy_materialization_for_join = 0;

SELECT '-- the column the value is computed from is read lazily';
SELECT extract(explain, 'Lazily read columns: .*') FROM (EXPLAIN actions = 1
    SELECT a.id, a.k, a.v1, a.x, b.id FROM (SELECT id, k, v1, coalesce(v1, 0) + v2 AS x FROM la) AS a
    RIGHT JOIN lb AS b ON a.k = b.k ORDER BY a.k, a.id, b.id LIMIT 10)
WHERE explain LIKE '%Lazily read columns%';
SELECT extract(explain, 'Lazily read columns: .*') FROM (EXPLAIN actions = 1
    SELECT b.id, b.k, c.a, c.res FROM lb AS b LEFT JOIN (SELECT k, a, toInt64(a) + 1 AS res FROM lc) AS c ON b.k = c.k
    ORDER BY b.k DESC, b.id LIMIT 10)
WHERE explain LIKE '%Lazily read columns%';

DROP TABLE la;
DROP TABLE lb;
DROP TABLE la2;
DROP TABLE lb2;
DROP TABLE lc;
