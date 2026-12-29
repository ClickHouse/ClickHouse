-- A row added by WITH FILL must show the filled or interpolated value in a selected column when an optimization rewrites the column.

SET optimize_uniq_to_count = 1;
SET explain_query_plan_default = 'legacy';

SELECT 'uniq, INTERPOLATE';
SELECT uniq(a) AS x FROM (SELECT number AS a, max(intDiv(number, 2) * 2) AS mb FROM numbers(4) GROUP BY a)
GROUP BY mb ORDER BY mb WITH FILL INTERPOLATE (x AS x + 100);
SELECT countIf(explain LIKE '%Function: count()%') FROM (EXPLAIN actions = 1
    SELECT uniq(a) AS x FROM (SELECT number AS a, max(intDiv(number, 2) * 2) AS mb FROM numbers(4) GROUP BY a)
    GROUP BY mb ORDER BY mb WITH FILL INTERPOLATE (x AS x + 100));
SELECT uniq(a) AS x FROM (SELECT number AS a, max(intDiv(number, 2) * 4) AS mb FROM numbers(6) GROUP BY a)
GROUP BY mb ORDER BY mb WITH FILL INTERPOLATE (x AS x + 100) LIMIT AFTER uniq(a) > 100;

SELECT 'uniq, sort key';
SELECT uniq(a) AS x FROM (SELECT number AS a FROM numbers(3) GROUP BY a) ORDER BY x WITH FILL FROM 0 TO 5;
SELECT uniq(a) AS x FROM (SELECT number AS a FROM numbers(3) GROUP BY a) ORDER BY uniq(a) WITH FILL FROM 0 TO 5;
SELECT uniq(a) AS x FROM (SELECT number AS a FROM numbers(3) GROUP BY a) ORDER BY 1 WITH FILL FROM 0 TO 5;
SELECT x FROM (SELECT uniq(a) AS u FROM (SELECT number AS a FROM numbers(3) GROUP BY a) ORDER BY u WITH FILL FROM 0 TO 5) AS s(x);
SELECT uniq(a) AS x FROM (SELECT number AS a, any(number % 2) AS g FROM numbers(6) GROUP BY a) GROUP BY g ORDER BY x, g WITH FILL FROM 0 TO 3;
SELECT uniq(a) AS x FROM (SELECT number AS a, any(number % 2) AS g FROM numbers(6) GROUP BY a) GROUP BY g ORDER BY (x, 1), g WITH FILL FROM 0 TO 3;

SELECT 'uniq, sort key in two sets of one query';
SELECT number, number IN (SELECT uniq(a) AS x FROM (SELECT number AS a FROM numbers(3) GROUP BY a) ORDER BY uniq(a) WITH FILL FROM 0 TO 5),
    number IN (SELECT count() AS x FROM (SELECT number AS a FROM numbers(3) GROUP BY a) ORDER BY uniq(a) WITH FILL FROM 0 TO 5)
FROM numbers(5);
SELECT number, number IN (SELECT count() AS x FROM (SELECT number AS a FROM numbers(3) GROUP BY a) ORDER BY uniq(a) WITH FILL FROM 0 TO 5),
    number IN (SELECT uniq(a) AS x FROM (SELECT number AS a FROM numbers(3) GROUP BY a) ORDER BY uniq(a) WITH FILL FROM 0 TO 5)
FROM numbers(5);

SELECT 'uniq, sort key in a query sent to a shard';
DROP TABLE IF EXISTS t_with_fill_remote;
CREATE TABLE t_with_fill_remote (a UInt64) ENGINE = Memory;
INSERT INTO t_with_fill_remote VALUES (0), (1), (2);
SELECT a FROM remote('127.0.0.1', currentDatabase(), t_with_fill_remote)
WHERE a IN (SELECT uniq(a) AS x FROM (SELECT a FROM t_with_fill_remote GROUP BY a) ORDER BY uniq(a) WITH FILL FROM 0 TO 5) ORDER BY a;
SELECT a FROM remote('127.0.0.1', currentDatabase(), t_with_fill_remote)
WHERE a IN (SELECT uniq(a) AS x FROM (SELECT a FROM t_with_fill_remote GROUP BY a) ORDER BY 1 WITH FILL FROM 0 TO 5) ORDER BY a;

SELECT 'uniq over rows that WITH FILL or arrayJoin adds after GROUP BY or DISTINCT';
SELECT uniq(a) FROM (SELECT a, max(b) AS m FROM values('a UInt64, b UInt64', (1, 0), (2, 2)) GROUP BY a ORDER BY m WITH FILL FROM 0 TO 5);
SELECT uniq(a) FROM (SELECT DISTINCT a FROM values('a UInt64, b UInt64', (1, 0), (2, 2)) ORDER BY b WITH FILL FROM 0 TO 5);
SELECT uniqExact(x) FROM (SELECT DISTINCT number % 3 AS x FROM numbers(6) GROUP BY 1 ORDER BY count() WITH FILL FROM 0 TO 6);
SELECT uniq(a) FROM (SELECT a, arrayJoin([1, 2]) AS z FROM values('a UInt64', (1), (2)) GROUP BY a);
SELECT uniq(a) FROM (SELECT a FROM values('a UInt64', (1), (2)) GROUP BY a ORDER BY arrayJoin([1, 2]));
SELECT uniq(a) FROM (SELECT a FROM values('a UInt64', (1), (2)) GROUP BY a HAVING arrayJoin([1, 2]) > 0);
SELECT uniq(a) FROM (SELECT a FROM values('a UInt64', (1), (2)) GROUP BY a QUALIFY arrayJoin([1, 2]) > 0);
SELECT uniq(a) FROM (SELECT a FROM values('a UInt64', (1), (2)) GROUP BY a LIMIT 2 BY arrayJoin([1, 2]));
SELECT uniq(a) FROM (SELECT a FROM values('a UInt64', (1), (2)) GROUP BY a) WHERE arrayJoin([1, 2]) > 0;
SELECT uniq(a) FROM (SELECT a FROM (SELECT [1, 1, 2] AS arr) ARRAY JOIN arr AS a GROUP BY a);
SELECT uniq(a) FROM (SELECT a FROM values('a UInt64', (1), (2)) GROUP BY a) ARRAY JOIN [1, 2] AS z;

SELECT 'tuple in the sorting prefix, selected as a whole and by element';
SELECT (a, b) AS t, a, b, g FROM values('a UInt64, b UInt64, g UInt64', (1, 2, 0), (1, 2, 2)) ORDER BY t, g WITH FILL;
SELECT a, b, g FROM values('a UInt64, b UInt64, g UInt64', (1, 2, 0), (1, 2, 2)) ORDER BY (a, b), g WITH FILL;
SELECT (a, b) AS t, g, a AS x FROM values('a UInt64, b UInt64, g UInt64', (1, 2, 0), (1, 2, 2)) ORDER BY g WITH FILL, t;
SELECT (a, b) AS t, g, b * 10 AS z FROM values('a UInt64, b UInt64, g UInt64', (1, 2, 0), (1, 2, 2)) ORDER BY t, g WITH FILL INTERPOLATE (z AS z + t.1);
SELECT 'tuple in the sorting prefix that is also an INTERPOLATE target';
SELECT (a, b) AS t, g FROM values('a UInt64, b UInt64, g UInt64', (1, 2, 0), (1, 2, 2)) ORDER BY t, g WITH FILL INTERPOLATE (t AS (t.1 + 10, t.2));
SELECT (a, b) AS t, (a, b) AS u, g FROM values('a UInt64, b UInt64, g UInt64', (1, 2, 0), (1, 2, 2)) ORDER BY t, g WITH FILL INTERPOLATE (u AS (u.1 + 10, u.2));
SELECT (a, b) AS t, g, b * 10 AS z FROM values('a UInt64, b UInt64, g UInt64', (1, 2, 0), (1, 2, 2)) ORDER BY t, g WITH FILL INTERPOLATE;

SELECT 'tuple in the sorting prefix, read in order';
DROP TABLE IF EXISTS t_with_fill_in_order;
CREATE TABLE t_with_fill_in_order (a Int64, b Int64, g UInt64) ENGINE = MergeTree ORDER BY (a, b, g);
INSERT INTO t_with_fill_in_order VALUES (1, 2, 0), (1, 2, 2), (1, 3, 1), (2, 1, 0);
INSERT INTO t_with_fill_in_order VALUES (1, 2, 4), (1, 3, 3), (2, 1, 1);
SELECT trimLeft(explain) FROM (EXPLAIN actions = 1 SELECT (a, b) AS t, g FROM t_with_fill_in_order ORDER BY t, g WITH FILL)
WHERE explain LIKE '%WITH FILL%' OR explain LIKE '%Virtual row%'
SETTINGS optimize_read_in_order = 1, query_plan_read_in_order = 1, read_in_order_use_virtual_row = 1, enable_parallel_replicas = 0;
SELECT trimLeft(explain) FROM (EXPLAIN actions = 1 SELECT (-a, -b) AS t, g FROM t_with_fill_in_order ORDER BY t DESC, g WITH FILL)
WHERE explain LIKE '%WITH FILL%'
SETTINGS optimize_read_in_order = 1, query_plan_read_in_order = 1, enable_parallel_replicas = 0;
SELECT (a, b) AS t, g FROM t_with_fill_in_order ORDER BY t, g WITH FILL LIMIT 6 SETTINGS optimize_read_in_order = 1;
SELECT (a, b) AS t, g FROM t_with_fill_in_order ORDER BY t, g DESC WITH FILL LIMIT 6 SETTINGS optimize_read_in_order = 1;
SELECT (b, 5, a) AS t, g FROM t_with_fill_in_order ORDER BY t, g WITH FILL LIMIT 6 SETTINGS optimize_read_in_order = 1;
DROP TABLE t_with_fill_in_order;

DROP TABLE IF EXISTS t_with_fill_substitute;
CREATE TABLE t_with_fill_substitute (k UInt64, a UInt64, b UInt64, c UInt32, CONSTRAINT c ASSUME a = b AND c = b) ENGINE = MergeTree ORDER BY b;
INSERT INTO t_with_fill_substitute VALUES (0, 5, 5, 5), (3, 8, 8, 8);
SET convert_query_to_cnf = 1, optimize_substitute_columns = 1;

SELECT 'constraint substitution, sort key';
SELECT countIf(explain LIKE '%column_name: a,%') > 0, countIf(explain LIKE '%column_name: b,%') > 0 -- only the filter is changed
FROM (EXPLAIN QUERY TREE SELECT a AS x FROM t_with_fill_substitute WHERE a < 100 ORDER BY k WITH FILL);
SELECT a AS x, a AS y FROM t_with_fill_substitute WHERE k < 100 ORDER BY x WITH FILL FROM 5 TO 9;
SELECT c AS x, c + 1 AS y FROM t_with_fill_substitute WHERE k < 100 ORDER BY 1 WITH FILL FROM 5 TO 9, y;
SELECT a + 1 AS x FROM t_with_fill_substitute WHERE k < 100 ORDER BY x WITH FILL FROM 6 TO 10;
SELECT a AS x, k FROM t_with_fill_substitute WHERE k < 100 ORDER BY x, k WITH FILL FROM 0 TO 4;
SELECT a AS x, k FROM t_with_fill_substitute WHERE k < 100 ORDER BY (x, 1), k WITH FILL FROM 0 TO 4;
SELECT x FROM (SELECT k, a AS x FROM t_with_fill_substitute WHERE k < 100 ORDER BY x WITH FILL FROM 5 TO 9);
SELECT a FROM remote('127.0.0.1', currentDatabase(), t_with_fill_remote)
WHERE a + 6 IN (SELECT a AS x FROM t_with_fill_substitute WHERE k < 100 ORDER BY x WITH FILL FROM 5 TO 9) ORDER BY a;
SELECT t1.a AS x, t2.a AS y FROM t_with_fill_substitute AS t1, t_with_fill_substitute AS t2 WHERE t1.k < 100 ORDER BY x WITH FILL, y;

SELECT 'constraint substitution, the selected column and the sort key become equal later';
SELECT a AS x FROM t_with_fill_substitute WHERE k < 100 ORDER BY if(1, a, a) WITH FILL FROM 5 TO 9;
SELECT if(1, a, a) AS x FROM t_with_fill_substitute WHERE k < 100 ORDER BY b WITH FILL FROM 5 TO 9;
SELECT sum(if(a > 5, 1, 0)) AS x FROM t_with_fill_substitute WHERE k < 100 GROUP BY k ORDER BY countIf(a > 5) WITH FILL FROM 0 TO 3
SETTINGS optimize_rewrite_sum_if_to_count_if = 1;
DROP TABLE IF EXISTS t_with_fill_constant;
CREATE TABLE t_with_fill_constant (k UInt64, s UInt8, a UInt64, z UInt8, d UInt8, e UInt8, CONSTRAINT c ASSUME k = s AND d = 1 AND e = multiIf(1, 1, z))
ENGINE = MergeTree ORDER BY z SETTINGS min_bytes_for_wide_part = 0;
INSERT INTO t_with_fill_constant VALUES (0, 0, 5, 0, 1, 1), (3, 3, 8, 1, 1, 1);
SELECT if(d, a, k) AS x FROM t_with_fill_constant WHERE k < 100 ORDER BY a WITH FILL FROM 5 TO 9;
SELECT if(e, a, k) AS x FROM t_with_fill_constant WHERE k < 100 ORDER BY a WITH FILL FROM 5 TO 9;
SELECT countIf(explain LIKE '%column_name: s,%') > 0 -- the filter keeps the column that the projection reads anyway
FROM (EXPLAIN QUERY TREE SELECT k FROM t_with_fill_constant WHERE k < 100 ORDER BY a WITH FILL);
DROP TABLE t_with_fill_constant;

SELECT 'constraint substitution, GROUP BY key that is not selected';
SELECT max(k) AS m, max(a) AS x FROM t_with_fill_substitute WHERE a < 100 GROUP BY a ORDER BY a WITH FILL FROM 5 TO 9;

SELECT 'constraint substitution, INTERPOLATE';
SELECT k, max(a) AS x FROM t_with_fill_substitute WHERE k < 100 GROUP BY k ORDER BY k WITH FILL INTERPOLATE (x AS x + 100);
SELECT k, a AS x, c AS y FROM t_with_fill_substitute WHERE k < 100 ORDER BY k WITH FILL INTERPOLATE (x AS x + y);

SELECT 'constraint substitution, the equal columns are filled differently';
SELECT a, b FROM t_with_fill_substitute WHERE k < 100 ORDER BY a WITH FILL INTERPOLATE (b AS b + 100);
SELECT k, a, b FROM t_with_fill_substitute WHERE k < 100 ORDER BY k WITH FILL INTERPOLATE (a AS a + 100, b AS b + 1000);
SELECT a, b FROM t_with_fill_substitute WHERE k < 100 ORDER BY b WITH FILL;
SELECT a AS x, k FROM t_with_fill_substitute WHERE k < 100 ORDER BY (b, 1), k WITH FILL FROM 0 TO 4;
SELECT k, b FROM t_with_fill_substitute WHERE k < 100 ORDER BY k WITH FILL, a INTERPOLATE;

SELECT 'constraint substitution, query-based parallel replicas';
SET enable_parallel_replicas = 2, automatic_parallel_replicas_mode = 0, max_parallel_replicas = 3, parallel_replicas_for_non_replicated_merge_tree = 1,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost', parallel_replicas_min_number_of_rows_per_replica = 0,
    parallel_replicas_local_plan = 0, parallel_replicas_plan_based = 0;
SELECT max(a) AS x FROM t_with_fill_substitute WHERE k < 100 GROUP BY k ORDER BY x WITH FILL FROM 5 TO 9;
SELECT k, max(a) AS x FROM t_with_fill_substitute WHERE k < 100 GROUP BY k ORDER BY k WITH FILL INTERPOLATE (x AS x + 100);
SELECT count() > 0 FROM (EXPLAIN SELECT k, max(a) AS x FROM t_with_fill_substitute WHERE k < 100 GROUP BY k ORDER BY k WITH FILL INTERPOLATE (x AS x + 100))
WHERE explain LIKE '%ReadFromRemoteParallelReplicas%';

DROP TABLE t_with_fill_substitute;
DROP TABLE t_with_fill_remote;
