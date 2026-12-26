-- The tables of a CROSS JOIN that do not contribute to the result of `min`, `max` or `DISTINCT` are replaced with `EXISTS`.

SET enable_analyzer = 1;
SET optimize_cross_join_to_exists = 1;

DROP TABLE IF EXISTS t;
DROP TABLE IF EXISTS t_small;
DROP TABLE IF EXISTS t_empty;

CREATE TABLE t (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t SELECT number FROM numbers(100000);

CREATE TABLE t_small (a UInt64, b String) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_small SELECT number, toString(number % 3) FROM numbers(10);

CREATE TABLE t_empty (a UInt64) ENGINE = MergeTree ORDER BY a;

SELECT '-- The query of the issue: the cross product of 10 billion rows is not computed';
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT max(t1.k) FROM t AS t1, t AS t2;
SELECT max(t1.k) FROM t AS t1, t AS t2;
SELECT min(t2.k), max(t2.k) FROM t AS t1, t AS t2;
SELECT count() FROM (SELECT DISTINCT t1.k FROM t AS t1, t AS t2);

SELECT '-- DISTINCT and GROUP BY without aggregate functions';
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT DISTINCT t1.b FROM t_small AS t1, t AS t2 ORDER BY t1.b;
SELECT DISTINCT t1.b FROM t_small AS t1, t AS t2 ORDER BY t1.b;
SELECT t1.b FROM t_small AS t1 CROSS JOIN t AS t2 GROUP BY t1.b ORDER BY t1.b;
SELECT t1.b, min(t1.a), maxIf(t1.a, t1.a < 5) FROM t_small AS t1, t AS t2 GROUP BY t1.b ORDER BY t1.b;

SELECT '-- The conditions on the replaced table are moved into EXISTS';
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT max(t1.k) FROM t AS t1, t_small AS t2 WHERE t1.k < 1000 AND t2.b = '1';
SELECT max(t1.k) FROM t AS t1, t_small AS t2 WHERE t1.k < 1000 AND t2.b = '1';
SELECT max(t1.k) FROM t AS t1, t_small AS t2 WHERE t1.k < 1000 AND t2.b = 'no such value';

SELECT '-- An empty table';
SELECT max(t1.k) FROM t AS t1, t_empty AS t2;
SELECT DISTINCT t1.k FROM t AS t1, t_empty AS t2;
SELECT max(t1.a) FROM t_empty AS t1, t AS t2;

SELECT '-- Several tables, subqueries and table functions';
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT max(t1.k) FROM t AS t1, t_small AS t2, (SELECT number FROM numbers(10)) AS t3, numbers(5) AS t4;
SELECT max(t1.k) FROM t AS t1, t_small AS t2, (SELECT number FROM numbers(10)) AS t3, numbers(5) AS t4;
SELECT DISTINCT t2.b FROM t AS t1, t_small AS t2, numbers(5) AS t3 ORDER BY t2.b;
SELECT max(t1.k) FROM t AS t1, t_small AS t2, numbers(0) AS t3;

SELECT '-- No columns are used: the first table is kept';
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT DISTINCT 1 FROM t AS t1, t AS t2;
SELECT DISTINCT 1 FROM t AS t1, t AS t2;

SELECT '-- Not rewritten: the result depends on the number of rows';
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT count(), max(t1.a) FROM t_small AS t1, t_small AS t2;
SELECT count(), max(t1.a) FROM t_small AS t1, t_small AS t2;
SELECT sum(t1.a) FROM t_small AS t1, t_small AS t2;
SELECT t1.a FROM t_small AS t1, numbers(2) AS t2 ORDER BY t1.a LIMIT 4;
SELECT DISTINCT t1.b, row_number() OVER (PARTITION BY t1.b ORDER BY t1.a) AS n FROM t_small AS t1, numbers(2) AS t2 ORDER BY t1.b, n LIMIT 3;

SELECT '-- Not rewritten: both tables are used';
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT DISTINCT t1.b, t2.number FROM t_small AS t1, numbers(2) AS t2 ORDER BY ALL;
SELECT DISTINCT t1.b, t2.number FROM t_small AS t1, numbers(2) AS t2 ORDER BY ALL;
SELECT max(t1.a) FROM t_small AS t1, numbers(20) AS t2 WHERE t1.a = t2.number + 3;
SELECT max(t1.a) FROM t_small AS t1, numbers(20) AS t2 WHERE t1.a + t2.number = 7;

SELECT '-- The setting is disabled';
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT max(t1.a) FROM t_small AS t1, t_small AS t2 SETTINGS optimize_cross_join_to_exists = 0;
SELECT max(t1.a) FROM t_small AS t1, t_small AS t2 SETTINGS optimize_cross_join_to_exists = 0;

DROP TABLE t;
DROP TABLE t_small;
DROP TABLE t_empty;
