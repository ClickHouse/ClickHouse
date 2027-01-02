-- Tags: shard

-- A constant that is a sort key and a selected column crosses the `LIMIT` of a shard with lazy materialization. A function
-- computed above the `LIMIT` still reads it as a constant.

SET query_plan_optimize_lazy_materialization = 1;
SET query_plan_max_limit_for_lazy_materialization = 10;
SET query_plan_lazy_materialization_for_join = 1;
SET enable_parallel_replicas = 0;
-- Pinned so that the joins keep the order they are written in.
SET enable_join_runtime_filters = 0;
SET query_plan_join_swap_table = 0;
SET query_plan_optimize_join_order_limit = 0;

DROP TABLE IF EXISTS l;
DROP TABLE IF EXISTS r;
DROP TABLE IF EXISTS w;

CREATE TABLE l (id UInt64, s String) ENGINE = MergeTree ORDER BY id;
CREATE TABLE r (id UInt64, v String) ENGINE = MergeTree ORDER BY id;
CREATE TABLE w (id UInt64, s String, arr Array(UInt64)) ENGINE = MergeTree ORDER BY id;

INSERT INTO l VALUES (1, 'a'), (2, 'b');
INSERT INTO r VALUES (2, 'x'), (3, 'y');
INSERT INTO w VALUES (1, 'a', [1, 2]), (2, 'b', [3]), (3, 'long', [4, 5]);

SELECT '-- the constant is the sort key';
SELECT * FROM (SELECT 'UTC' AS tz, toDateTime(id, 'UTC') FROM remote('127.0.0.{2,3}', currentDatabase(), l) ORDER BY tz LIMIT 10) ORDER BY ALL;
SELECT * FROM (SELECT 'UTC' AS tz, toDateTime(id, 'UTC') FROM remote('127.0.0.{1,2}', currentDatabase(), l) ORDER BY tz LIMIT 10) ORDER BY ALL;
SELECT * FROM (SELECT toFixedString(s, 3), 3 AS k FROM remote('127.0.0.{2,3}', currentDatabase(), l) ORDER BY k LIMIT 10) ORDER BY ALL;
SELECT * FROM (SELECT CAST(s, 'FixedString(3)'), 'FixedString(3)' AS k FROM remote('127.0.0.{2,3}', currentDatabase(), l) ORDER BY k LIMIT 10) ORDER BY ALL;

SELECT '-- the constant is an argument of the sort key';
SELECT * FROM (SELECT 3 AS k, toFixedString(toString(id), 3) AS d, toFixedString(s, 3) FROM remote('127.0.0.{2,3}', currentDatabase(), l) ORDER BY d LIMIT 10) ORDER BY ALL;

SELECT '-- above a join';
SELECT * FROM (
    SELECT 'UTC' AS tz, toDateTime(a.id, 'UTC'), a.s FROM remote('127.0.0.{2,3}', currentDatabase(), l) AS a JOIN r AS b ON a.id = b.id
    ORDER BY tz LIMIT 10) ORDER BY ALL;

SELECT '-- a constant of the right side of a LEFT JOIN is not a constant above the join';
SELECT * FROM (
    SELECT a.id, a.s, t.k, toString(t.k) FROM remote('127.0.0.{2,3}', currentDatabase(), l) AS a LEFT JOIN (SELECT id, 5 AS k FROM r) AS t ON a.id = t.id
    ORDER BY t.k LIMIT 10) ORDER BY ALL;

-- With `serialize_query_plan = 1` the plan of a shard is shown before the shard optimizes it.
SELECT '-- the columns are read lazily on both shards';
SELECT countIf(explain LIKE '%LazilyRead%') FROM (
    EXPLAIN distributed = 1 SELECT 'UTC' AS tz, toDateTime(id, 'UTC') FROM remote('127.0.0.{2,3}', currentDatabase(), l) ORDER BY tz LIMIT 10)
SETTINGS serialize_query_plan = 0;
SELECT countIf(explain LIKE '%LazilyRead%') FROM (
    EXPLAIN distributed = 1 SELECT 'UTC' AS tz, toDateTime(a.id, 'UTC'), a.s FROM remote('127.0.0.{2,3}', currentDatabase(), l) AS a JOIN r AS b ON a.id = b.id
    ORDER BY tz LIMIT 10)
SETTINGS serialize_query_plan = 0;

SELECT countIf(explain LIKE '%LazilyRead%') FROM (
    EXPLAIN distributed = 1 SELECT a.id, a.s, t.k, toString(t.k) FROM remote('127.0.0.{2,3}', currentDatabase(), l) AS a LEFT JOIN (SELECT id, 5 AS k FROM r) AS t ON a.id = t.id
    ORDER BY t.k LIMIT 10)
SETTINGS serialize_query_plan = 0;

-- One condition moves to PREWHERE and returns the constant. The condition that stays below the sort reads the constant too.
SELECT '-- a filter that PREWHERE has cut';
SET optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1, move_all_conditions_to_prewhere = 0;
SELECT * FROM (
    SELECT 3 AS k, toFixedString(s, 3), arr FROM remote('127.0.0.{2,3}', currentDatabase(), w) WHERE id + 3 > 0 AND length(s) < 3
    ORDER BY id * 2 LIMIT 10) ORDER BY ALL;
SELECT countIf(explain LIKE '%LazilyRead%') FROM (
    EXPLAIN distributed = 1 SELECT 3 AS k, toFixedString(s, 3), arr FROM remote('127.0.0.{2,3}', currentDatabase(), w) WHERE id + 3 > 0 AND length(s) < 3
    ORDER BY id * 2 LIMIT 10)
SETTINGS serialize_query_plan = 0;

SELECT '-- above ARRAY JOIN in a distributed plan';
SELECT * FROM (SELECT 3 AS k, toFixedString(concat(p, materialize('x')), 3) FROM (SELECT arrayJoin(['a', 'b']) AS p)) ORDER BY ALL
SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 1;

DROP TABLE l;
DROP TABLE r;
DROP TABLE w;
