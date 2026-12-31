-- Tags: no-random-merge-tree-settings, no-parallel-replicas

-- Regression test for https://github.com/ClickHouse/ClickHouse/issues/105855
--
-- Before the fix, the analyzer did not push an outer `WHERE` through a
-- subquery containing a `LEFT JOIN` onto a `Distributed` (or `remote(...)`)
-- table — the predicate stayed on the initiator, so every shard ran the
-- full join over its entire data before the predicate filtered the result.
--
-- The bailout was in `addFilters` in `ReadFromRemote.cpp` ("Case with JOIN
-- is not supported so far."). The fix lets the predicate ride into the
-- subquery sent to shards as a `HAVING`, which the downstream analyzer
-- promotes to `WHERE` and pushes through the JOIN onto the eligible side.

SET allow_push_predicate_ast_for_distributed_subqueries = 1;
SET prefer_localhost_replica = 0;
SET enable_parallel_replicas = 0;
SET joined_subquery_requires_alias = 0;
-- The check below reads the SQL text sent to the shards, which a serialized query plan does not have.
SET serialize_query_plan = 0;

DROP TABLE IF EXISTS t_left_join_pushdown_left;
DROP TABLE IF EXISTS t_left_join_pushdown_right;

CREATE TABLE t_left_join_pushdown_left
(
    col1 UInt64,
    col2 UInt32,
    col3 String,
    timestamp DateTime
)
ENGINE = MergeTree
ORDER BY (timestamp);

CREATE TABLE t_left_join_pushdown_right
(
    col2 UInt32,
    lookup String
)
ENGINE = MergeTree
ORDER BY col2;

INSERT INTO t_left_join_pushdown_left
SELECT number, number % 100, 'a' || toString(number % 1000), toDateTime('2026-05-20 00:00:00') + INTERVAL number SECOND
FROM numbers(10000);

INSERT INTO t_left_join_pushdown_right
SELECT number, 'lk' || toString(number) FROM numbers(500);

-- Run the buggy form (outer WHERE on a subquery containing a JOIN to
-- a remote table). After the fix, the SQL that ClickHouse serializes
-- to remote shards must include a HAVING/WHERE that carries the
-- outer-query predicate. Before the fix, the remote received the
-- unfiltered `SELECT * FROM left LEFT JOIN right` and ran the full
-- join over its entire dataset before the initiator filtered.
SET log_queries = 1;
SELECT col1
FROM (
    SELECT *
    FROM remote('127.0.0.{1,2}', currentDatabase(), t_left_join_pushdown_left)
    LEFT JOIN t_left_join_pushdown_right USING (col2)
)
WHERE timestamp >= '2026-05-20 00:00:10'
  AND timestamp < '2026-05-20 00:00:20'
  AND col3 = 'a50'
FORMAT Null;

SYSTEM FLUSH LOGS query_log;

-- Inspect the SQL the initiator actually sent to the shards.
-- After the fix it must contain the outer-query predicate (visible
-- through any of the column names referenced by the WHERE — we use
-- `col3` and the `'a50'` literal since either alone is specific enough
-- to be unambiguous in this test).
SELECT 'remote_subquery_has_predicate';
SELECT
    countIf(query ILIKE '%a50%') > 0 AND countIf(query ILIKE '%LEFT JOIN%') > 0
        AS remote_query_carries_outer_where
FROM system.query_log
WHERE type = 'QueryStart'
  AND is_initial_query = 0
  AND has(databases, currentDatabase())
  AND query ILIKE concat('%', currentDatabase(), '%t_left_join_pushdown_left%')
  AND event_time >= now() - INTERVAL 5 MINUTE;

-- The pushed predicate must not change the result.
SELECT 'results';
-- A window function in the subquery: the predicate is not pushed, `count() OVER ()` still sees every row.
SELECT max(c), count()
FROM (
    SELECT col2, count() OVER () AS c
    FROM remote('127.0.0.{1,2}', currentDatabase(), t_left_join_pushdown_left) AS l
    LEFT JOIN t_left_join_pushdown_right AS r USING (col2)
)
WHERE col2 = 5;
-- A condition on a column of the right side of a `LEFT JOIN` that the unmatched rows fill with the default.
SELECT count()
FROM (
    SELECT l.col2 AS x, r.col2 AS y
    FROM remote('127.0.0.{1,2}', currentDatabase(), t_left_join_pushdown_left) AS l
    LEFT JOIN (SELECT * FROM t_left_join_pushdown_right WHERE col2 < 50) AS r ON l.col2 = r.col2
)
WHERE y = 0;
-- Aggregation in the subquery: the predicate stays in `HAVING`.
SELECT count(), sum(cnt)
FROM (
    SELECT col2, lookup, count() AS cnt
    FROM remote('127.0.0.{1,2}', currentDatabase(), t_left_join_pushdown_left) AS l
    LEFT JOIN (SELECT * FROM t_left_join_pushdown_right WHERE col2 < 50) AS r USING (col2)
    GROUP BY col2, lookup
)
WHERE lookup = '';
-- With `prefer_column_name_to_alias` the shard would resolve `number` in the pushed predicate to the column of `l`,
-- not to `l.number + 1`: the predicate is not pushed.
SELECT *
FROM
(
    SELECT l.number + 1 AS number
    FROM remote('127.0.0.{1,2}', numbers(3)) AS l
    LEFT JOIN (SELECT toUInt64(1) AS k) AS r ON l.number = r.k
)
WHERE number = 2
SETTINGS prefer_column_name_to_alias = 1;

DROP TABLE t_left_join_pushdown_left;
DROP TABLE t_left_join_pushdown_right;
