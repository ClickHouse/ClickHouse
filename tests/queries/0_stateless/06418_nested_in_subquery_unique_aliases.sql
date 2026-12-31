-- Tags: shard

-- The tables of every IN subquery get their aliases from a new visitor. Each of the 29 nested INs must be revisited
-- once, not once per enclosing IN, which takes minutes; `max_execution_time` is checked only after the analysis.
-- The limit leaves room for a server under emulation, which is about 40 times slower.
SELECT 1 IN (SELECT 1 IN (SELECT 1 IN (SELECT 1 IN (SELECT 1 IN (SELECT 1 IN (SELECT 1 IN (SELECT 1 IN (SELECT 1 IN (SELECT 1 IN (SELECT 1 IN (SELECT 1 IN (SELECT 1 IN (SELECT 1 IN (SELECT 1 IN (SELECT 1 IN (SELECT 1 IN (SELECT 1 IN (SELECT 1 IN (SELECT 1 IN (SELECT 1 IN (SELECT 1 IN (SELECT 1 IN (SELECT 1 IN (SELECT 1 IN (SELECT 1 IN (SELECT 1 IN (SELECT 1 IN (SELECT 1 IN (SELECT 1))))))))))))))))))))))))))))) SETTINGS max_execution_time = 120;

-- An IN inside the left argument of another IN.
SELECT (1 IN (SELECT 1 IN (SELECT 1))) IN (SELECT 1 IN (SELECT 1));

DROP TABLE IF EXISTS t1;
DROP TABLE IF EXISTS t2;
DROP TABLE IF EXISTS t3;
DROP TABLE IF EXISTS t4;
CREATE TABLE t1 (a UInt64) ENGINE = MergeTree ORDER BY a;
CREATE TABLE t2 (a UInt64) ENGINE = MergeTree ORDER BY a;
CREATE TABLE t3 (a UInt64) ENGINE = MergeTree ORDER BY a;
CREATE TABLE t4 (a UInt64) ENGINE = MergeTree ORDER BY a;
INSERT INTO t1 SELECT number + 1 FROM numbers(10);
INSERT INTO t2 SELECT number + 2 FROM numbers(7);
INSERT INTO t3 SELECT number + 3 FROM numbers(5);
INSERT INTO t4 SELECT number + 4 FROM numbers(3);

SELECT count() FROM t1 WHERE a IN (SELECT a FROM t2 WHERE a IN (SELECT a FROM t3 WHERE a IN (SELECT a FROM t4)));
SELECT count() FROM t1 WHERE (a IN (SELECT a FROM t2 WHERE a IN (SELECT a FROM t3))) IN (SELECT a IN (SELECT a FROM t4) FROM t4);
SELECT count() FROM t1 WHERE (a IN (SELECT a FROM t2 WHERE a IN (SELECT a FROM t3))) IN (SELECT (a IN (SELECT a FROM t4)) IN (SELECT 1) FROM t2);
WITH s AS (SELECT a FROM t2 WHERE a IN (SELECT a FROM t3)) SELECT count() FROM t1 WHERE a IN s AND (a + 1) IN s;

-- The table aliases of the analyzed query tree.
SELECT replaceRegexpOne(replaceRegexpOne(replaceAll(trimLeft(explain), currentDatabase() || '.', ''), ' id: \\d+,', ''), 'table_name: .*temporary_table_name: (_materialized_cte_\\w+)_\\d+', 'table_name: \\1') FROM (EXPLAIN QUERY TREE passes = 1 SELECT count() FROM t1 WHERE a IN (SELECT a FROM t2 WHERE a IN (SELECT a FROM t3 WHERE a IN (SELECT a FROM t4)))) WHERE match(explain, 'alias: __table\\d+');
SELECT '-';
SELECT replaceRegexpOne(replaceRegexpOne(replaceAll(trimLeft(explain), currentDatabase() || '.', ''), ' id: \\d+,', ''), 'table_name: .*temporary_table_name: (_materialized_cte_\\w+)_\\d+', 'table_name: \\1') FROM (EXPLAIN QUERY TREE passes = 1 SELECT count() FROM t1 WHERE (a IN (SELECT a FROM t2 WHERE a IN (SELECT a FROM t3))) IN (SELECT (a IN (SELECT a FROM t4)) IN (SELECT 1) FROM t2)) WHERE match(explain, 'alias: __table\\d+');
SELECT '-';
SELECT replaceRegexpOne(replaceRegexpOne(replaceAll(trimLeft(explain), currentDatabase() || '.', ''), ' id: \\d+,', ''), 'table_name: .*temporary_table_name: (_materialized_cte_\\w+)_\\d+', 'table_name: \\1') FROM (EXPLAIN QUERY TREE passes = 1 WITH s AS (SELECT a FROM t2 WHERE a IN (SELECT a FROM t3)) SELECT count() FROM t1 WHERE a IN s AND (a + 1) IN s) WHERE match(explain, 'alias: __table\\d+');
SELECT '-';
-- A reused materialized CTE stays a TABLE node whose child is the CTE query.
SET enable_materialized_cte = 1;
SELECT replaceRegexpOne(replaceRegexpOne(replaceAll(trimLeft(explain), currentDatabase() || '.', ''), ' id: \\d+,', ''), 'table_name: .*temporary_table_name: (_materialized_cte_\\w+)_\\d+', 'table_name: \\1') FROM (EXPLAIN QUERY TREE passes = 1 WITH s AS MATERIALIZED (SELECT a FROM t2 WHERE a IN (SELECT a FROM t3)) SELECT count() FROM t1 WHERE a IN s AND (a + 1) IN s) WHERE match(explain, 'alias: __table\\d+');
WITH s AS MATERIALIZED (SELECT a FROM t2 WHERE a IN (SELECT a FROM t3)) SELECT count() FROM t1 WHERE a IN s AND (a + 1) IN s;

SELECT count() FROM remote('127.0.0.{1,2}', currentDatabase(), t1) WHERE a IN (SELECT a FROM t2 WHERE a IN (SELECT a FROM t3 WHERE a IN (SELECT a FROM t4)));
SELECT count() FROM remote('127.0.0.{1,2}', currentDatabase(), t1) WHERE (a IN (SELECT a FROM t2 WHERE a IN (SELECT a FROM t3))) IN (SELECT a IN (SELECT a FROM t4) FROM t4);
SELECT count() FROM remote('127.0.0.{1,2}', currentDatabase(), t1) WHERE (a IN (SELECT a FROM t2 WHERE a IN (SELECT a FROM t3))) IN (SELECT (a IN (SELECT a FROM t4)) IN (SELECT 1) FROM t2);
SELECT count() FROM remote('127.0.0.{1,2}', currentDatabase(), t1) WHERE a GLOBAL IN (SELECT a FROM t2 WHERE a IN (SELECT a FROM t3 WHERE a IN (SELECT a FROM t4)));

DROP TABLE t1;
DROP TABLE t2;
DROP TABLE t3;
DROP TABLE t4;
