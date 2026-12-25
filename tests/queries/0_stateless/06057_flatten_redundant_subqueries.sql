-- `FlattenRedundantSubqueriesPass`: a subquery in `FROM` that passes all rows of its table expression through
-- unchanged is removed, and the outer query reads the table expression directly.

-- `FlattenRedundantSubqueriesPass` keeps the subqueries with `enable_parallel_replicas`, which the test runner randomizes.
SET enable_parallel_replicas = 0;
SET enable_analyzer = 1;
SET optimize_flatten_redundant_subqueries = 1;

DROP TABLE IF EXISTS t_flatten;
DROP TABLE IF EXISTS t_flatten_replacing;
DROP TABLE IF EXISTS t_flatten_src;
DROP TABLE IF EXISTS t_flatten_dst;
DROP TABLE IF EXISTS t_flatten_mv;
DROP VIEW IF EXISTS v_flatten;

CREATE TABLE t_flatten (a UInt64, b String, arr Array(UInt8), al UInt64 ALIAS a + 100) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_flatten SELECT number, toString(number), range(number % 3) FROM numbers(10);

SELECT '-- flattened';

EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT * FROM (SELECT * FROM t_flatten);
SELECT * FROM (SELECT * FROM t_flatten) ORDER BY a LIMIT 3;

-- Renamed columns, unused columns, and a filter in the outer query.
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT x FROM (SELECT a AS x, b AS y, arr FROM t_flatten) WHERE y != '3';
SELECT x FROM (SELECT a AS x, b AS y, arr FROM t_flatten) WHERE y != '3' ORDER BY x;

-- A chain of redundant subqueries.
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT y FROM (SELECT x AS y FROM (SELECT a AS x FROM (SELECT a FROM t_flatten))) WHERE y > 7;
SELECT y FROM (SELECT x AS y FROM (SELECT a AS x FROM (SELECT a FROM t_flatten))) WHERE y > 7 ORDER BY y;

-- A redundant subquery over a subquery that is not redundant.
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT * FROM (SELECT * FROM (SELECT a FROM t_flatten WHERE a > 7));
SELECT * FROM (SELECT * FROM (SELECT a FROM t_flatten WHERE a > 7)) ORDER BY a;

EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT * FROM (SELECT * FROM (SELECT 1 AS c UNION ALL SELECT 2 AS c));
SELECT * FROM (SELECT * FROM (SELECT 1 AS c UNION ALL SELECT 2 AS c)) ORDER BY c;

-- The clauses of the outer query.
EXPLAIN SYNTAX run_query_tree_passes = 1
SELECT x % 3 AS k, count(), sum(x), arraySort(groupArray(y)) FROM (SELECT a AS x, b AS y FROM t_flatten) GROUP BY k HAVING count() > 1 ORDER BY k LIMIT 2;
SELECT x % 3 AS k, count(), sum(x), arraySort(groupArray(y)) FROM (SELECT a AS x, b AS y FROM t_flatten) GROUP BY k HAVING count() > 1 ORDER BY k LIMIT 2;
SELECT DISTINCT x % 3 AS k FROM (SELECT a AS x FROM t_flatten) ORDER BY k;
SELECT x, row_number() OVER (PARTITION BY x % 2 ORDER BY x DESC) AS rn FROM (SELECT a AS x FROM t_flatten) QUALIFY rn = 1 ORDER BY x;
SELECT x FROM (SELECT a AS x FROM t_flatten) ORDER BY x DESC LIMIT 1 BY x % 2;
SELECT count() FROM (SELECT * FROM t_flatten);
SELECT x, grouping(x), count() FROM (SELECT a AS x FROM t_flatten WHERE a < 2) GROUP BY ROLLUP(x) ORDER BY x, grouping(x);
SELECT arrayMap(e -> e + x, y) FROM (SELECT a AS x, arr AS y FROM t_flatten) ORDER BY x LIMIT 3;
SELECT x, y FROM (SELECT a AS x, al AS y FROM t_flatten) WHERE x % 4 = 0 ORDER BY x WITH FILL INTERPOLATE (y AS y + 1);

-- An ALIAS column and a subcolumn.
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT al FROM (SELECT al FROM t_flatten) WHERE al > 107;
SELECT al FROM (SELECT al FROM t_flatten) WHERE al > 107 ORDER BY al;
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT x.size0 FROM (SELECT arr AS x FROM t_flatten);
SELECT x.size0 AS s, count() FROM (SELECT arr AS x FROM t_flatten) GROUP BY s ORDER BY s;

-- The source expression of a constant.
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT toTypeName(x) FROM (SELECT a AS x FROM t_flatten);
SELECT toTypeName(x) FROM (SELECT a AS x FROM t_flatten) LIMIT 1;

-- A table function, `FINAL`, a view, a CTE.
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT number FROM (SELECT number FROM numbers(3));
SELECT number FROM (SELECT number FROM numbers(3)) ORDER BY number;

CREATE TABLE t_flatten_replacing (k UInt64, v UInt64) ENGINE = ReplacingMergeTree ORDER BY k;
SYSTEM STOP MERGES t_flatten_replacing;
INSERT INTO t_flatten_replacing VALUES (1, 1), (2, 1);
INSERT INTO t_flatten_replacing VALUES (1, 2);
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT k, v FROM (SELECT * FROM t_flatten_replacing FINAL) WHERE v = 1;
SELECT k, v FROM (SELECT * FROM t_flatten_replacing FINAL) WHERE v = 1 ORDER BY k;

CREATE VIEW v_flatten AS SELECT a, b FROM t_flatten;
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT b FROM (SELECT * FROM v_flatten) WHERE a = 3;
SELECT b FROM (SELECT * FROM v_flatten) WHERE a = 3;

EXPLAIN SYNTAX run_query_tree_passes = 1 WITH s AS (SELECT a AS x FROM t_flatten) SELECT x FROM s WHERE x > 8;
WITH s AS (SELECT a AS x FROM t_flatten) SELECT x FROM s WHERE x > 8;

WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM (SELECT * FROM r) WHERE n < 5) SELECT * FROM (SELECT * FROM r) ORDER BY n;

-- `IN` and correlated subqueries.
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT count() FROM t_flatten WHERE a IN (SELECT x FROM (SELECT a AS x FROM t_flatten) WHERE x < 3);
SELECT count() FROM t_flatten WHERE a IN (SELECT x FROM (SELECT a AS x FROM t_flatten) WHERE x < 3);
SELECT x, (SELECT count() FROM t_flatten AS t2 WHERE t2.a < s.x) AS c FROM (SELECT a AS x FROM t_flatten) AS s ORDER BY x LIMIT 4;

-- `group_by_use_nulls` makes the key Nullable.
SELECT x, count() FROM (SELECT a AS x FROM t_flatten WHERE a < 3) GROUP BY ROLLUP(x) ORDER BY x SETTINGS group_by_use_nulls = 1;
SELECT x, count() FROM (SELECT * FROM (SELECT a AS x FROM t_flatten WHERE a < 3)) GROUP BY ROLLUP(x) ORDER BY x SETTINGS group_by_use_nulls = 1;

-- A subquery sent to remote servers.
SELECT count() FROM remote('127.0.0.{1,2}', currentDatabase(), t_flatten) WHERE a IN (SELECT x FROM (SELECT a AS x FROM t_flatten) WHERE x < 3);
SELECT count() FROM remote('127.0.0.{1,2}', currentDatabase(), t_flatten) AS r INNER JOIN (SELECT x FROM (SELECT a AS x FROM t_flatten)) AS j ON r.a = j.x;

-- A materialized view reads the inserted block, also through a flattened subquery.
CREATE TABLE t_flatten_src (a UInt64) ENGINE = MergeTree ORDER BY a;
CREATE TABLE t_flatten_dst (x UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO t_flatten_src VALUES (1), (2);
CREATE MATERIALIZED VIEW t_flatten_mv TO t_flatten_dst AS SELECT x FROM (SELECT a AS x FROM t_flatten_src) WHERE x != 4;
INSERT INTO t_flatten_src VALUES (3), (4), (5);
SELECT x FROM t_flatten_dst ORDER BY x;

INSERT INTO t_flatten_src SELECT * FROM (SELECT a + 10 FROM t_flatten_src);
SELECT x FROM t_flatten_dst ORDER BY x;

SELECT '-- not flattened';

-- The subquery changes the rows.
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT * FROM (SELECT a FROM t_flatten WHERE a > 5);
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT * FROM (SELECT a FROM t_flatten ORDER BY a LIMIT 2);
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT * FROM (SELECT DISTINCT b FROM t_flatten);
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT * FROM (SELECT a FROM t_flatten GROUP BY a);
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT * FROM (SELECT a FROM t_flatten LIMIT 1 BY b);
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT * FROM (SELECT a FROM t_flatten ARRAY JOIN arr);
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT * FROM (SELECT arrayJoin(arr) AS e FROM t_flatten);
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT * FROM (SELECT t1.a FROM t_flatten AS t1 INNER JOIN t_flatten AS t2 ON t1.a = t2.a);

-- The subquery computes an expression.
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT * FROM (SELECT a + 1 AS c FROM t_flatten);

-- The subquery selects a column twice.
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT * FROM (SELECT a AS x, a AS y FROM t_flatten);

-- The subquery has its own settings.
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT * FROM (SELECT a FROM t_flatten SETTINGS max_threads = 1);

-- The outer query has `PREWHERE` or `JOIN`.
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT k, v FROM (SELECT * FROM t_flatten_replacing FINAL) PREWHERE v = 1;
SELECT k, v FROM (SELECT * FROM t_flatten_replacing FINAL) PREWHERE v = 1 ORDER BY k; -- { serverError ILLEGAL_PREWHERE }
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT s.a FROM (SELECT a FROM t_flatten) AS s INNER JOIN t_flatten AS t ON s.a = t.a;

-- The subquery reads a remote table.
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT * FROM (SELECT a FROM remote('127.0.0.{1,2}', currentDatabase(), t_flatten));
SELECT count(), uniqExact(hostName()) FROM (SELECT a FROM remote('127.0.0.{1,2}', currentDatabase(), t_flatten)) SETTINGS distributed_group_by_no_merge = 1;

-- The setting is disabled.
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT * FROM (SELECT a FROM t_flatten) SETTINGS optimize_flatten_redundant_subqueries = 0;

DROP VIEW v_flatten;
DROP TABLE t_flatten_mv;
DROP TABLE t_flatten_dst;
DROP TABLE t_flatten_src;
DROP TABLE t_flatten_replacing;
DROP TABLE t_flatten;
