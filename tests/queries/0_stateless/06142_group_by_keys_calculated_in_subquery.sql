-- A GROUP BY key that the subquery in FROM calculates from other keys is a function of those keys:
-- it is replaced by its expression and removed from the keys, like a function of keys written in place.
-- Such queries come from the Kusto and LogsQL dialects, where a calculated key is a column of a subquery.

SET optimize_group_by_function_keys = 1, group_by_use_nulls = 0, enable_parallel_replicas = 0;

DROP TABLE IF EXISTS t_keys_in_subquery;
CREATE TABLE t_keys_in_subquery (k UInt32, s String, v UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_keys_in_subquery SELECT number % 10, toString(number % 7), number FROM numbers(1000);

SELECT '-- functions of a key';
SELECT k, x, y, count() FROM (SELECT *, k + 1 AS x, toString(k * 2) AS y FROM t_keys_in_subquery) GROUP BY k, x, y ORDER BY k LIMIT 3;
SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') FROM (EXPLAIN SELECT k, x, y, count() FROM (SELECT *, k + 1 AS x, toString(k * 2) AS y FROM t_keys_in_subquery) GROUP BY k, x, y) WHERE explain LIKE '%Keys:%';

SELECT '-- a renamed key and functions of it, with the keys in ORDER BY';
SELECT x0, x1, x2, count() AS c FROM (SELECT * EXCEPT k, k AS x0, k - 1 AS x1, k - 2 AS x2 FROM t_keys_in_subquery) GROUP BY x0, x1, x2 ORDER BY c DESC, x0 ASC, x1 ASC, x2 ASC LIMIT 3;
SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') FROM (EXPLAIN SELECT x0, x1, x2, count() AS c FROM (SELECT * EXCEPT k, k AS x0, k - 1 AS x1, k - 2 AS x2 FROM t_keys_in_subquery) GROUP BY x0, x1, x2 ORDER BY c DESC, x0 ASC, x1 ASC, x2 ASC LIMIT 3) WHERE explain LIKE '%Keys:%';

SELECT '-- a function of two keys';
SELECT k, s, ks, count() FROM (SELECT k, s, concat(toString(k), '-', s) AS ks FROM t_keys_in_subquery) GROUP BY k, s, ks ORDER BY k, s LIMIT 3;
SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') FROM (EXPLAIN SELECT k, s, ks, count() FROM (SELECT k, s, concat(toString(k), '-', s) AS ks FROM t_keys_in_subquery) GROUP BY k, s, ks) WHERE explain LIKE '%Keys:%';

SELECT '-- a constant of the subquery';
SELECT c, k, count() FROM (SELECT *, 1 AS c FROM t_keys_in_subquery) GROUP BY c, k ORDER BY k LIMIT 3;
SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') FROM (EXPLAIN SELECT c, k, count() FROM (SELECT *, 1 AS c FROM t_keys_in_subquery) GROUP BY c, k) WHERE explain LIKE '%Keys:%';

SELECT '-- the replaced key in other parts of the query';
SELECT k, x, sum(x), max(v) FROM (SELECT *, k + 1 AS x FROM t_keys_in_subquery) WHERE x != 5 GROUP BY k, x HAVING x > 7 ORDER BY x DESC;
SELECT x AS renamed, k, count() FROM (SELECT *, k + 1 AS x FROM t_keys_in_subquery) GROUP BY k, x ORDER BY renamed DESC LIMIT 2;
SELECT k, x, count() FROM (SELECT *, k % 3 AS x FROM t_keys_in_subquery) GROUP BY k, x ORDER BY k LIMIT 1 BY x;

SELECT '-- a subquery with an aggregation';
SELECT k, x, sum(c) FROM (SELECT k, k + 1 AS x, count() AS c FROM t_keys_in_subquery GROUP BY k) GROUP BY k, x ORDER BY k LIMIT 3;
SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') FROM (EXPLAIN SELECT k, x, sum(c) FROM (SELECT k, k + 1 AS x, count() AS c FROM t_keys_in_subquery GROUP BY k) GROUP BY k, x) WHERE explain LIKE '%Keys:%';

SELECT '-- a subquery that reads from a distributed table is calculated by other servers, with their time zones and default settings: the keys stay';
SELECT k, x, count() FROM (SELECT k, k + 1 AS x FROM remote('127.0.0.{1,2}', currentDatabase(), t_keys_in_subquery)) GROUP BY k, x ORDER BY k LIMIT 3;
SELECT explain LIKE '%Keys: %, %' AS two_keys FROM (EXPLAIN SELECT k, x, count() FROM (SELECT k, k + 1 AS x FROM remote('127.0.0.{1,2}', currentDatabase(), t_keys_in_subquery)) GROUP BY k, x) WHERE explain LIKE '%Keys:%';
SELECT explain LIKE '%Keys: %, %' AS two_keys FROM (EXPLAIN SELECT k, x, count() FROM (SELECT k, k + 1 AS x FROM (SELECT * FROM remote('127.0.0.{1,2}', currentDatabase(), t_keys_in_subquery))) GROUP BY k, x) WHERE explain LIKE '%Keys:%';
SELECT explain LIKE '%Keys: %, %' AS two_keys FROM (EXPLAIN SELECT k, x, count() FROM (SELECT k, toString(toDateTime(k)) AS x FROM remote('127.0.0.2', currentDatabase(), t_keys_in_subquery)) WHERE x = '1970-01-01 00:00:01' GROUP BY k, x) WHERE explain LIKE '%Keys:%';

SELECT '-- with parallel replicas, a subquery that reads from a local table is calculated by other servers as well: the keys stay';
SELECT k, x, count() FROM (SELECT k, k + 1 AS x FROM t_keys_in_subquery) GROUP BY k, x ORDER BY k LIMIT 3 SETTINGS enable_parallel_replicas = 1, max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost', parallel_replicas_for_non_replicated_merge_tree = 1;
SELECT k, x, count() FROM (SELECT k, k + 1 AS x FROM t_keys_in_subquery) GROUP BY k, x ORDER BY k LIMIT 3 SETTINGS enable_parallel_replicas = 1, max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost', parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_local_plan = 0;
SELECT min(explain LIKE '%Keys: %, %') AS two_keys FROM (EXPLAIN SELECT k, x, count() FROM (SELECT k, k + 1 AS x FROM t_keys_in_subquery) GROUP BY k, x SETTINGS enable_parallel_replicas = 1) WHERE explain LIKE '%Keys:%';

SELECT '-- not a function of the keys: the expression reads a column that is not a key';
SELECT k, x, count() FROM (SELECT k, k + v % 2 AS x FROM t_keys_in_subquery) GROUP BY k, x ORDER BY k, x LIMIT 3;
SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') FROM (EXPLAIN SELECT k, x, count() FROM (SELECT k, k + v % 2 AS x FROM t_keys_in_subquery) GROUP BY k, x) WHERE explain LIKE '%Keys:%';

SELECT '-- not a function of the keys: the source column is not a key itself';
SELECT x, y, count() FROM (SELECT k + 1 AS x, k + 2 AS y FROM t_keys_in_subquery) GROUP BY x, y ORDER BY x LIMIT 3;
SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') FROM (EXPLAIN SELECT x, y, count() FROM (SELECT k + 1 AS x, k + 2 AS y FROM t_keys_in_subquery) GROUP BY x, y) WHERE explain LIKE '%Keys:%';

SELECT '-- not deterministic';
SELECT k, x, count() FROM (SELECT k, k + rand() % 1 AS x FROM t_keys_in_subquery) GROUP BY k, x ORDER BY k LIMIT 3;
SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') FROM (EXPLAIN SELECT k, x, count() FROM (SELECT k, k + rand() % 1 AS x FROM t_keys_in_subquery) GROUP BY k, x) WHERE explain LIKE '%Keys:%';

SELECT '-- the keys that ORDER BY with LIMIT starts with stay keys: the aggregation keeps only the first groups by them';
SELECT x, k, count() FROM (SELECT k, k + 1 AS x FROM t_keys_in_subquery) GROUP BY x, k ORDER BY x LIMIT 3;
SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') FROM (EXPLAIN SELECT x, k, count() FROM (SELECT k, k + 1 AS x FROM t_keys_in_subquery) GROUP BY x, k ORDER BY x LIMIT 3) WHERE explain LIKE '%Keys:%';
SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') FROM (EXPLAIN SELECT x, k, count() FROM (SELECT k, k + 1 AS x FROM t_keys_in_subquery) GROUP BY x, k ORDER BY x) WHERE explain LIKE '%Keys:%';
SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') FROM (EXPLAIN SELECT k, x, count() FROM (SELECT k, k + 1 AS x FROM t_keys_in_subquery) GROUP BY k, x ORDER BY k LIMIT 3) WHERE explain LIKE '%Keys:%';
SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') FROM (EXPLAIN SELECT x, k, count() AS c FROM (SELECT k, k + 1 AS x FROM t_keys_in_subquery) GROUP BY x, k ORDER BY c DESC, x LIMIT 3) WHERE explain LIKE '%Keys:%';

SELECT '-- the two sides of a join of a table with itself are different columns';
SELECT k, x, count() FROM (SELECT l.number AS k, r.number + 1 AS x FROM numbers(2) AS l CROSS JOIN numbers(2) AS r) GROUP BY k, x ORDER BY k, x;
SELECT k, x, y, count() FROM (SELECT l.number AS k, r.number AS x, l.number + 1 AS y FROM numbers(2) AS l CROSS JOIN numbers(2) AS r) GROUP BY k, x, y ORDER BY k, x;
SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') FROM (EXPLAIN SELECT k, x, count() FROM (SELECT l.k AS k, r.k + 1 AS x FROM t_keys_in_subquery AS l INNER JOIN t_keys_in_subquery AS r ON l.v = r.v) GROUP BY k, x) WHERE explain LIKE '%Keys:%';
SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') FROM (EXPLAIN SELECT k, x, count() FROM (SELECT l.k AS k, l.k + 1 AS x FROM t_keys_in_subquery AS l INNER JOIN t_keys_in_subquery AS r ON l.v = r.v) GROUP BY k, x) WHERE explain LIKE '%Keys:%';

SELECT '-- the rows that WITH FILL adds are not calculated by the expression';
SELECT k, x, count() FROM (SELECT number AS k, number + 10 AS x FROM numbers(1) ORDER BY x WITH FILL FROM 10 TO 13) GROUP BY k, x ORDER BY k, x;
SELECT k, x, count() FROM (SELECT number AS k, number + 10 AS x FROM numbers(1) ORDER BY k WITH FILL FROM 0 TO 3) GROUP BY k, x ORDER BY k, x;
SELECT k, x, count() FROM (SELECT number AS k, number + 10 AS x FROM numbers(1) ORDER BY k WITH FILL FROM 0 TO 3 INTERPOLATE (x AS 7)) GROUP BY k, x ORDER BY k, x;
SELECT k, x, count() FROM (SELECT number AS k, number + 10 AS x FROM numbers(1)) GROUP BY k, x ORDER BY x WITH FILL FROM 10 TO 13;

SELECT '-- the keys 0 and -0 of a floating point type are one group, but a function tells them apart';
SELECT k, x, count() FROM (SELECT k, reinterpretAsUInt64(k) AS x FROM (SELECT arrayJoin([-0., 0.]) AS k)) GROUP BY k, x ORDER BY x;
SELECT k, x, count() FROM (SELECT k, 1 / k AS x FROM (SELECT arrayJoin([-0., 0.]) AS k)) GROUP BY k, x ORDER BY x;
SELECT k.1, x, count() FROM (SELECT k, reinterpretAsUInt64(k.1) AS x FROM (SELECT arrayJoin([(-0., 1), (0., 1)]) AS k)) GROUP BY k, x ORDER BY x;
SELECT k, x, count() FROM (SELECT k, reinterpretAsUInt64(assumeNotNull(k)) AS x FROM (SELECT arrayJoin([-0., 0., NULL]) AS k)) GROUP BY k, x ORDER BY x, k;
SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') FROM (EXPLAIN SELECT f, x, count() FROM (SELECT f, f + 1 AS x FROM (SELECT toFloat64(k) AS f FROM t_keys_in_subquery)) GROUP BY f, x) WHERE explain LIKE '%Keys:%';

SELECT '-- a constant that every server calculates is not a constant of the subquery';
SELECT h = hostName(), k, count() FROM (SELECT hostName() AS h, k FROM t_keys_in_subquery) GROUP BY h, k ORDER BY k LIMIT 2;
SELECT explain LIKE '%Keys: %, k' AS two_keys FROM (EXPLAIN SELECT h, k, count() FROM (SELECT hostName() AS h, k FROM t_keys_in_subquery) GROUP BY h, k) WHERE explain LIKE '%Keys:%';
SELECT explain LIKE '%Keys: %, k' AS two_keys FROM (EXPLAIN SELECT h, k, count() FROM (SELECT concat(toString(k), hostName()) AS h, k FROM t_keys_in_subquery) GROUP BY h, k) WHERE explain LIKE '%Keys:%';

SELECT '-- in a distributed query a constant of a server is a function, and every server that runs the subquery calculates its own value';
SELECT h, k, count() FROM (SELECT shardNum() AS h, dummy AS k FROM remote('127.0.0.{1,2}', system.one) LIMIT 10) GROUP BY h, k ORDER BY h, k;
SELECT h, k, count() FROM (SELECT shardNum() AS h, dummy AS k FROM remote('127.0.0.{1,2}', system.one)) GROUP BY h, k ORDER BY h, k;
SELECT h, k, count() FROM (SELECT shardNum() * 10 + dummy AS h, dummy AS k FROM remote('127.0.0.{1,2}', system.one) LIMIT 10) GROUP BY h, k ORDER BY h, k;
SELECT explain LIKE '%Keys: %, %' AS two_keys FROM (EXPLAIN SELECT h, k, count() FROM (SELECT shardNum() AS h, dummy AS k FROM remote('127.0.0.{1,2}', system.one) LIMIT 10) GROUP BY h, k) WHERE explain LIKE '%Keys:%';

SELECT '-- a subquery with its own settings can calculate another value from the same arguments';
SELECT k, x, count() FROM (SELECT dummy AS k, toString(toDateTime(dummy)) AS x FROM remote('127.0.0.2', system.one) SETTINGS session_timezone = 'Asia/Tokyo') WHERE x = '1970-01-01 09:00:00' GROUP BY k, x ORDER BY k SETTINGS session_timezone = 'UTC';
SELECT k, x, count() FROM (SELECT dummy AS k, toString(toDateTime(dummy)) AS x FROM remote('127.0.0.2', system.one) LIMIT 10 SETTINGS session_timezone = 'Asia/Tokyo') WHERE x = '1970-01-01 09:00:00' GROUP BY k, x ORDER BY k SETTINGS session_timezone = 'UTC';
SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') FROM (EXPLAIN SELECT k, x, count() FROM (SELECT k, toString(toDateTime(k)) AS x FROM t_keys_in_subquery SETTINGS session_timezone = 'Asia/Tokyo') GROUP BY k, x SETTINGS session_timezone = 'UTC') WHERE explain LIKE '%Keys:%';
SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') FROM (EXPLAIN SELECT k, x, count() FROM (SELECT k, toString(toDateTime(k)) AS x FROM t_keys_in_subquery) GROUP BY k, x SETTINGS session_timezone = 'UTC') WHERE explain LIKE '%Keys:%';

SELECT '-- totals keep the defaults of the keys';
SELECT k, x, count() FROM (SELECT *, k + 1 AS x FROM t_keys_in_subquery WHERE k < 2) GROUP BY k, x WITH TOTALS ORDER BY k;
SELECT k, x, sum(c) FROM (SELECT k, k + 1 AS x, count() AS c FROM t_keys_in_subquery WHERE k < 2 GROUP BY k WITH TOTALS) GROUP BY k, x ORDER BY k;

SELECT '-- the optimization is disabled';
SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') FROM (EXPLAIN SELECT k, x, count() FROM (SELECT *, k + 1 AS x FROM t_keys_in_subquery) GROUP BY k, x SETTINGS optimize_group_by_function_keys = 0) WHERE explain LIKE '%Keys:%';

SELECT '-- the Kusto dialect';
SET enable_kusto_dialect = 1;
SET dialect = 'kusto';
t_keys_in_subquery | summarize c = count() by k, k1 = k - 1, k2 = k - 2 | sort by k asc | take 3;
SET dialect = 'clickhouse';

DROP TABLE t_keys_in_subquery;
