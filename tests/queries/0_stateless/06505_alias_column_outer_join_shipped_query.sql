-- Tags: shard

-- An outer JOIN fills the columns of a row without a match with default values or NULLs, `ALIAS` columns included.
-- A query that is sent to another server must not compute an `ALIAS` column from the filled values: `plus1` of a row without a match is 0, not 1.

SET enable_parallel_replicas = 0, join_use_nulls = 0, prefer_global_in_and_join = 0;

DROP TABLE IF EXISTS d;
DROP TABLE IF EXISTS j;
DROP TABLE IF EXISTS t;
DROP TABLE IF EXISTS l;

CREATE TABLE l (id UInt64, a1 UInt64 ALIAS id + 100, a2 UInt64 ALIAS id + 100) ENGINE = MergeTree ORDER BY id;
CREATE TABLE t
(
    id UInt64, price Int64, k Int64, arr Array(Int64),
    one UInt8 ALIAS 1,
    plus1 Int64 ALIAS price + 1,
    neg Array(Int64) ALIAS arrayMap(x -> -x, [price]),
    addk Array(Int64) ALIAS arrayMap(x -> x + k, [price])
)
ENGINE = MergeTree ORDER BY id;
-- `plus5` exists only in the `Distributed` table.
CREATE TABLE d (id UInt64, price Int64, plus5 Int64 ALIAS price + 5) ENGINE = Distributed(test_cluster_two_shards, currentDatabase(), t);
CREATE TABLE j (id UInt64, price Int64, plus1 Int64 ALIAS price + 1) ENGINE = Join(SEMI, LEFT, id);

INSERT INTO l VALUES (1), (2);
INSERT INTO j (id, price) VALUES (1, 10);
INSERT INTO t VALUES (1, 10, 5, [1, 2]), (3, 30, 6, [3]);

SELECT 'LEFT, RIGHT and FULL JOIN';
SELECT g.id, y.plus1 FROM remote('127.0.0.{1,2}', currentDatabase(), l) AS g LEFT JOIN t AS y ON g.id = y.id ORDER BY ALL;
SELECT g.id, y.plus1 FROM remote('127.0.0.{1,2}', currentDatabase(), t) AS y RIGHT JOIN l AS g ON g.id = y.id ORDER BY ALL;
SELECT g.id, g.a1, y.id, y.plus1 FROM remote('127.0.0.{1,2}', currentDatabase(), l) AS g FULL JOIN t AS y ON g.id = y.id ORDER BY ALL;

-- `one` is a constant in the whole query, as in a query without `remote`.
SELECT * FROM remote('127.0.0.2', currentDatabase(), l) AS g LEFT JOIN t AS y ON g.id = y.id ORDER BY ALL SETTINGS asterisk_include_alias_columns = 1;

SELECT 'join_use_nulls';
SELECT g.id, y.neg FROM remote('127.0.0.{1,2}', currentDatabase(), l) AS g LEFT JOIN t AS y ON g.id = y.id ORDER BY ALL SETTINGS join_use_nulls = 1;
SELECT g.id, y.addk FROM remote('127.0.0.{1,2}', currentDatabase(), l) AS g LEFT JOIN t AS y ON g.id = y.id ORDER BY ALL SETTINGS join_use_nulls = 1;
SELECT g.id, y.neg FROM remote('127.0.0.{1,2}', currentDatabase(), l) AS g LEFT SEMI JOIN t AS y ON g.id = y.id ORDER BY ALL SETTINGS join_use_nulls = 1;

SELECT 'PREWHERE';
-- `PREWHERE` filters `t` before the JOIN: the row with id 1 is gone, so no row of `l` has a match.
SELECT g.id, y.plus1 FROM remote('127.0.0.{1,2}', currentDatabase(), l) AS g LEFT JOIN t AS y ON g.id = y.id PREWHERE y.plus1 > 11 ORDER BY ALL;
SELECT g.id, y.plus1 FROM remote('127.0.0.{1,2}', currentDatabase(), l) AS g GLOBAL LEFT JOIN t AS y ON g.id = y.id PREWHERE y.plus1 > 11 ORDER BY ALL;
-- Without columns it belongs to the leftmost table: no row of `t` is left, but each row of `l` is returned.
SELECT g.id, y.plus1 FROM remote('127.0.0.{1,2}', currentDatabase(), t) AS y RIGHT JOIN l AS g ON g.id = y.id PREWHERE 0 ORDER BY ALL;

SELECT 'join_algorithm = direct';
SELECT g.id, y.plus1 FROM l AS g LEFT JOIN t AS y ON g.id = y.id ORDER BY ALL SETTINGS join_algorithm = 'direct';
SELECT g.id, y.plus1 FROM remote('127.0.0.{1,2}', currentDatabase(), l) AS g LEFT JOIN t AS y ON g.id = y.id ORDER BY ALL SETTINGS join_algorithm = 'direct', serialize_query_plan = 0;
-- Not supported: a row number depends on which rows are read, and a constant column cannot be filled for a row without a match.
SELECT g.id, y.n FROM l AS g LEFT JOIN (SELECT id, rowNumberInAllBlocks() AS n FROM t) AS y ON g.id = y.id SETTINGS join_algorithm = 'direct'; -- { serverError NOT_IMPLEMENTED }
SELECT g.id, y.c FROM l AS g LEFT JOIN (SELECT id, 7 AS c FROM t) AS y ON g.id = y.id SETTINGS join_algorithm = 'direct', join_use_nulls = 1; -- { serverError NOT_IMPLEMENTED }
-- A SEMI JOIN fills no rows, so the `Join` table stays usable for `direct`.
SELECT g.id, y.plus1 FROM remote('127.0.0.{1,2}', currentDatabase(), l) AS g LEFT SEMI JOIN j AS y ON g.id = y.id ORDER BY ALL SETTINGS join_algorithm = 'direct', serialize_query_plan = 0;

SELECT 'two such tables in the subquery of a GLOBAL JOIN';
SELECT g.id, q.p1, q.p2 FROM remote('127.0.0.{1,2}', currentDatabase(), l) AS g GLOBAL LEFT JOIN
    (SELECT b.id AS id, x.plus1 AS p1, y.plus1 AS p2 FROM l AS b LEFT JOIN t AS x ON b.id = x.id LEFT JOIN t AS y ON b.id = y.id) AS q ON g.id = q.id ORDER BY ALL;

SELECT 'prefer_global_in_and_join';
SELECT g.id, y.plus1 FROM remote('127.0.0.{1,2}', currentDatabase(), l) AS g LEFT JOIN t AS y ON g.id = y.id ORDER BY ALL SETTINGS prefer_global_in_and_join = 1;
-- The limit applies only to a table that is sent to the other server, so the error shows that the JOIN is GLOBAL.
SELECT g.id, y.plus1 FROM remote('127.0.0.{1,2}', currentDatabase(), l) AS g LEFT JOIN t AS y ON g.id = y.id ORDER BY ALL
SETTINGS prefer_global_in_and_join = 1, max_rows_to_transfer = 1, transfer_overflow_mode = 'throw'; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

SELECT 'ALIAS column of a Distributed table';
SELECT g.id, y.plus5 FROM d AS y RIGHT JOIN l AS g ON g.id = y.id ORDER BY ALL;

SELECT 'two ALIAS columns with the same expression';
SELECT g.a1, g.a2, y.plus1, count() FROM remote('127.0.0.{1,2}', currentDatabase(), l) AS g LEFT JOIN t AS y ON g.id = y.id GROUP BY ALL ORDER BY ALL;

SELECT 'parallel replicas';
SET enable_parallel_replicas = 1, max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, automatic_parallel_replicas_mode = 0, parallel_replicas_plan_based = 0;

SELECT g.id, y.one, y.plus1 FROM l AS g LEFT JOIN t AS y ON g.id = y.id ORDER BY ALL SETTINGS parallel_replicas_local_plan = 0;
SELECT g.id, y.one, y.plus1 FROM l AS g LEFT JOIN t AS y ON g.id = y.id ORDER BY ALL SETTINGS parallel_replicas_local_plan = 1;
SELECT g.id, y.plus1, a FROM t AS y ARRAY JOIN y.arr AS a GLOBAL RIGHT JOIN l AS g ON g.id = y.id ORDER BY ALL SETTINGS parallel_replicas_local_plan = 0;
SELECT g.id, y.plus1, a FROM t AS y ARRAY JOIN y.arr AS a GLOBAL RIGHT JOIN l AS g ON g.id = y.id ORDER BY ALL SETTINGS parallel_replicas_local_plan = 1;

DROP TABLE d;
DROP TABLE j;
DROP TABLE t;
DROP TABLE l;
