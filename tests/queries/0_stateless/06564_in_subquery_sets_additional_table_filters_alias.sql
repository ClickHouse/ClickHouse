-- Tags: shard
-- https://github.com/ClickHouse/ClickHouse/issues/148205
-- `IN` subqueries that differ only in the alias of a table are different expressions when `additional_table_filters` matches the alias.

DROP TABLE IF EXISTS t;
DROP TABLE IF EXISTS t_src;
DROP TABLE IF EXISTS l;
DROP TABLE IF EXISTS r;

CREATE TABLE t (n UInt64) ENGINE = MergeTree ORDER BY n;
CREATE TABLE t_src (n UInt64) ENGINE = MergeTree ORDER BY n;
INSERT INTO t VALUES (1), (2), (3), (4);
INSERT INTO t_src VALUES (1), (2), (3);

SELECT 'WHERE, both orders';
SELECT arraySort(groupArray(n)) FROM t_src WHERE n IN (SELECT n FROM t_src AS t) OR n IN (SELECT n FROM t_src AS u)
SETTINGS additional_table_filters = {'t': 'n = 1', 'u': 'n > 1'};
SELECT arraySort(groupArray(n)) FROM t_src WHERE n IN (SELECT n FROM t_src AS u) OR n IN (SELECT n FROM t_src AS t)
SETTINGS additional_table_filters = {'t': 'n = 1', 'u': 'n > 1'};

SET additional_table_filters = {'a': 'n = 1', 'b': 'n > 2'};

SELECT arraySort(groupArray(n)) FROM t WHERE n IN (SELECT n FROM t AS a) OR n IN (SELECT n FROM t AS b);
SELECT arraySort(groupArray(n)) FROM t WHERE n IN (SELECT n FROM t AS b) OR n IN (SELECT n FROM t AS a);

SELECT 'SELECT, filters for both aliases';
SELECT n, n IN (SELECT n FROM t AS a), n IN (SELECT n FROM t AS b) FROM t ORDER BY n;

SELECT 'SELECT, a filter for one alias';
SELECT n, n IN (SELECT n FROM t AS a), n IN (SELECT n FROM t AS b) FROM t ORDER BY n
SETTINGS additional_table_filters = {'a': 'n = 1'};

SELECT 'ORDER BY';
SELECT groupArray(n) FROM (SELECT n FROM t ORDER BY n IN (SELECT n FROM t AS a) DESC, n IN (SELECT n FROM t AS b) DESC, n);

SELECT 'LIMIT BY';
SELECT arraySort(groupArray(n)) FROM (SELECT n FROM t ORDER BY n LIMIT 1 BY n IN (SELECT n FROM t AS a), n IN (SELECT n FROM t AS b));

SELECT 'GROUP BY, a function of a key';
SELECT count() FROM (SELECT count() FROM t GROUP BY n IN (SELECT n FROM t AS a), toString(n IN (SELECT n FROM t AS b)));

SELECT 'GROUP BY, an aggregate function of a key';
SELECT arraySort(groupArray((x, y)))
FROM (SELECT n IN (SELECT n FROM t AS a) AS x, max(n IN (SELECT n FROM t AS b)) AS y FROM t GROUP BY x);

SELECT 'GROUPING SETS';
SELECT arraySort(groupArray((g, c)))
FROM
(
    SELECT g, count() AS c
    FROM
    (
        SELECT grouping(n IN (SELECT n FROM t AS b)) AS g
        FROM t
        GROUP BY GROUPING SETS ((n IN (SELECT n FROM t AS a)), (n IN (SELECT n FROM t AS b)))
    )
    GROUP BY g
);

SELECT 'inside additional_table_filters, both orders';
SELECT arraySort(groupArray(n)) FROM t AS src
SETTINGS additional_table_filters = {'src': 'n IN (SELECT n FROM t AS a) OR n IN (SELECT n FROM t AS b)', 'a': 'n = 1', 'b': 'n > 2'};
SELECT arraySort(groupArray(n)) FROM t AS src
SETTINGS additional_table_filters = {'src': 'n IN (SELECT n FROM t AS b) OR n IN (SELECT n FROM t AS a)', 'a': 'n = 1', 'b': 'n > 2'};

SELECT 'inside additional_result_filter, both orders';
SELECT n FROM t ORDER BY n SETTINGS additional_result_filter = 'n IN (SELECT n FROM t AS a) OR n IN (SELECT n FROM t AS b)';
SELECT n FROM t ORDER BY n SETTINGS additional_result_filter = 'n IN (SELECT n FROM t AS b) OR n IN (SELECT n FROM t AS a)';

SELECT 'number of sets: no filters, equal filters, different filters';
SELECT count() FROM (EXPLAIN SELECT n IN (SELECT n FROM t AS a), n IN (SELECT n FROM t AS b) FROM t
    SETTINGS enable_parallel_replicas = 0, additional_table_filters = {}) WHERE explain ILIKE '%CreatingSet %';
SELECT count() FROM (EXPLAIN SELECT n IN (SELECT n FROM t AS a), n IN (SELECT n FROM t AS b) FROM t
    SETTINGS enable_parallel_replicas = 0, additional_table_filters = {'a': 'n = 1', 'b': 'n = 1'}) WHERE explain ILIKE '%CreatingSet %';
SELECT count() FROM (EXPLAIN SELECT n IN (SELECT n FROM t AS a), n IN (SELECT n FROM t AS b) FROM t
    SETTINGS enable_parallel_replicas = 0, additional_table_filters = {'a': 'n = 1', 'b': 'n > 2'}) WHERE explain ILIKE '%CreatingSet %';

CREATE TABLE l (n UInt64) ENGINE = ReplacingMergeTree ORDER BY n;
CREATE TABLE r (n UInt64, v UInt64) ENGINE = ReplacingMergeTree(v) ORDER BY n;
SYSTEM STOP MERGES r;
INSERT INTO l VALUES (1);
INSERT INTO r VALUES (1, 1);
INSERT INTO r VALUES (1, 2);

SELECT 'FINAL of a joined table: from the setting, explicit, none';
SELECT count() FROM l FINAL LEFT JOIN r AS a ON l.n = a.n SETTINGS analyzer_compatibility_apply_final_to_all_joined_tables = 1;
SELECT count() FROM l FINAL LEFT JOIN r AS a FINAL ON l.n = a.n;
SELECT count() FROM l FINAL LEFT JOIN r AS a ON l.n = a.n;

SELECT 'IN over a remote table, both orders';
SELECT arraySort(groupArray(n)) FROM t
WHERE n IN (SELECT n FROM remote('127.0.0.{1,2}', currentDatabase(), t) AS a) OR n IN (SELECT n FROM remote('127.0.0.{1,2}', currentDatabase(), t) AS b);
SELECT arraySort(groupArray(n)) FROM t
WHERE n IN (SELECT n FROM remote('127.0.0.{1,2}', currentDatabase(), t) AS b) OR n IN (SELECT n FROM remote('127.0.0.{1,2}', currentDatabase(), t) AS a);

-- The shards see only the unique aliases of the tables and return one column for both expressions, so they stay equal here.
SELECT n, n IN (SELECT n FROM t AS a) AS x, n IN (SELECT n FROM t AS b) AS y
FROM remote('127.0.0.{1,2}', currentDatabase(), t) ORDER BY n FORMAT Null;
-- For each `GLOBAL IN` they get a table, so the two expressions are different columns.
SELECT n, n GLOBAL IN (SELECT n FROM t AS a) AS x, n GLOBAL IN (SELECT n FROM t AS b) AS y
FROM remote('127.0.0.{1,2}', currentDatabase(), t) ORDER BY n FORMAT Null;

DROP TABLE t;
DROP TABLE t_src;
DROP TABLE l;
DROP TABLE r;
