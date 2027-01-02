-- A DISTINCT must stay when a column computed between it and the GROUP BY (or the inner DISTINCT) has the name of the key.
-- The names coincide only for this nesting, so every query is wrapped into a subquery exactly once.

SET enable_parallel_replicas = 0, analyzer_inline_views = 0, max_threads = 1;
SET query_plan_enable_optimizations = 1, query_plan_remove_redundant_distinct = 1, explain_query_plan_default = 'legacy';

CREATE TABLE t (k UInt64) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE t_lag (k UInt64) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE t_cast (k UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t VALUES (0), (1), (2), (3);
INSERT INTO t_lag VALUES (0), (1), (2);
INSERT INTO t_cast VALUES (1), (4294967297), (2), (4294967298);

CREATE VIEW v_key AS SELECT t.k AS k, count() AS c FROM t GROUP BY t.k;
CREATE VIEW v_div AS SELECT intDiv(t.k, 2) AS k FROM t GROUP BY t.k;
CREATE VIEW v_div_remote AS SELECT intDiv(r.k, 2) AS k FROM remote('127.0.0.{1,2}', currentDatabase(), t) AS r GROUP BY r.k;
CREATE VIEW v_count AS SELECT count() AS k FROM t GROUP BY t.k;
CREATE VIEW v_cast (k UInt32) AS SELECT t_cast.k AS k FROM t_cast GROUP BY t_cast.k;
CREATE VIEW v_div_key AS SELECT intDiv(t.k, 2) AS k FROM (SELECT k * 2 AS k FROM t) AS t GROUP BY intDiv(t.k, 2);
CREATE VIEW v_distinct AS SELECT DISTINCT t.k AS k FROM t;
CREATE VIEW v_distinct_lag AS SELECT DISTINCT lag(t_lag.k) OVER (ORDER BY t_lag.k) AS k FROM t_lag;

SELECT 'GROUP BY, computed column';
SELECT * FROM (SELECT DISTINCT k FROM v_div) ORDER BY ALL;
SELECT 'GROUP BY over two shards, computed column';
SELECT * FROM (SELECT DISTINCT k FROM v_div_remote) ORDER BY ALL;
SELECT 'GROUP BY, conversion to the type of the view column';
SELECT * FROM (SELECT DISTINCT k FROM v_cast) ORDER BY ALL;
SELECT 'GROUP BY, the expression of the key over the key';
SELECT * FROM (SELECT DISTINCT intDiv(k, 2) FROM v_div_key) ORDER BY ALL;
SELECT 'GROUP BY, the expression of the key over the key, without a view';
SELECT * FROM (SELECT DISTINCT intDiv(rowNumberInAllBlocks(), 2) FROM (SELECT intDiv(rowNumberInAllBlocks(), 2) AS r FROM t GROUP BY r)) ORDER BY ALL;
SELECT 'GROUP BY, computed column below a window';
SELECT * FROM (SELECT DISTINCT k, count() OVER () FROM v_div) ORDER BY ALL;
SELECT 'GROUP BY, aggregate function below a window';
SELECT * FROM (SELECT DISTINCT k, count() OVER () FROM v_count) ORDER BY ALL;
SELECT 'DISTINCT, the same window function';
SELECT * FROM (SELECT DISTINCT lag(k) OVER (ORDER BY k) FROM v_distinct_lag) ORDER BY ALL;
SELECT 'DISTINCT, the same window function, without a view';
SELECT * FROM (SELECT DISTINCT count() OVER (ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM (SELECT DISTINCT count() OVER (ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM t)) ORDER BY ALL;

SELECT 'Number of DISTINCT steps where the DISTINCT is redundant';
SELECT 'key', count() FROM (EXPLAIN SELECT * FROM (SELECT DISTINCT k FROM v_key)) WHERE explain ILIKE '%Distinct%';
SELECT 'key and computed column', count() FROM (EXPLAIN SELECT * FROM (SELECT DISTINCT k, k + 1 FROM v_key)) WHERE explain ILIKE '%Distinct%';
SELECT 'key and window', count() FROM (EXPLAIN SELECT * FROM (SELECT DISTINCT k, count() OVER () FROM v_key)) WHERE explain ILIKE '%Distinct%';
SELECT 'key and window, filter above', count() FROM (EXPLAIN SELECT * FROM (SELECT DISTINCT k, w FROM (SELECT k, c, count() OVER () AS w FROM v_key) WHERE c > 0)) WHERE explain ILIKE '%Distinct%';
SELECT 'inner DISTINCT (2 steps) below a window', count() FROM (EXPLAIN SELECT * FROM (SELECT DISTINCT k FROM (SELECT k, count() OVER () AS w FROM v_distinct WHERE k < 100 ORDER BY w))) WHERE explain ILIKE '%Distinct%';

DROP TABLE v_distinct_lag, v_distinct, v_div_key, v_cast, v_count, v_div_remote, v_div, v_key, t_cast, t_lag, t;
