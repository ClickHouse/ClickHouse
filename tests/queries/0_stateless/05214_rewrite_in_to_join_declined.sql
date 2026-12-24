-- Which `IN (subquery)` the in to join rewrite declines, and that each one keeps its set.

SET enable_analyzer = 1;
SET allow_correlated_subqueries = 1;
SET rewrite_in_to_join = 1;

DROP TABLE IF EXISTS s;
DROP TABLE IF EXISTS t;
DROP TABLE IF EXISTS w;

CREATE TABLE s (k UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE t (id UInt64, b UInt64, arr Array(UInt64)) ENGINE = MergeTree ORDER BY id;
CREATE TABLE w (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k;

INSERT INTO s VALUES (1), (2);
INSERT INTO t VALUES (1, 1, [1, 2]), (2, 3, [5]), (3, 4, [7]);
INSERT INTO w VALUES (1, 1), (2, 3), (3, 2);
SELECT '-- IN with a constant left argument';
SELECT countIf(explain LIKE '%Join%') > 0, countIf(explain LIKE '%Set%') > 0
FROM (EXPLAIN SELECT count() FROM t WHERE 1 IN (SELECT k FROM s));

SELECT '-- IN with a SimpleAggregateFunction target';
SELECT countIf(explain LIKE '%Join%') > 0, countIf(explain LIKE '%Set%') > 0
FROM (EXPLAIN SELECT materialize(toUInt8(2)) IN (SELECT anySimpleState(toUInt8(1))));
SELECT materialize(toUInt8(2)) IN (SELECT anySimpleState(toUInt8(1)));
SELECT materialize(toUInt8(1)) IN (SELECT anySimpleState(true));

SELECT '-- IN inside PREWHERE';
SELECT countIf(explain LIKE '%Join%') > 0, countIf(explain LIKE '%Set%') > 0
FROM (EXPLAIN SELECT count() FROM t PREWHERE id IN (SELECT k FROM s));

SELECT '-- IN inside a lambda';
SELECT countIf(explain LIKE '%Join%') > 0, countIf(explain LIKE '%Set%') > 0
FROM (EXPLAIN SELECT count() FROM t WHERE arrayExists(z -> z IN (SELECT k FROM s), arr));

SELECT '-- IN inside `indexHint` that is the whole WHERE';
SELECT countIf(explain LIKE '%Join%') > 0, countIf(explain LIKE '%Set%') > 0
FROM (EXPLAIN SELECT count() FROM t WHERE indexHint(id IN (SELECT k FROM s)));

SELECT '-- `nullIn`';
SELECT countIf(explain LIKE '%Join%') > 0, countIf(explain LIKE '%Set%') > 0
FROM (EXPLAIN SELECT count() FROM t WHERE id IN (SELECT k FROM s) SETTINGS transform_null_in = 1);

SELECT '-- IN inside INTERPOLATE';
SELECT countIf(explain LIKE '%Join%') > 0, countIf(explain LIKE '%Set%') > 0
FROM (EXPLAIN SELECT id, b FROM t ORDER BY id WITH FILL FROM 1 TO 5 INTERPOLATE (b AS b + (b IN (SELECT k FROM s))));

SELECT groupArray((id, b)) FROM (SELECT id, b FROM t ORDER BY id WITH FILL FROM 1 TO 5 INTERPOLATE (b AS b + (b IN (SELECT k FROM s))));

SELECT '-- A `DateTime64` key against a column that cannot hold its sub-second part';
SELECT countIf(explain LIKE '%Join%') > 0, countIf(explain LIKE '%Set%') > 0
FROM (EXPLAIN SELECT count() FROM t WHERE toDateTime64(id, 3) IN (SELECT toDateTime(k) FROM s));

SELECT '-- A `DateTime64` key against a `DateTime64` column of a smaller scale';
SELECT countIf(explain LIKE '%Join%') > 0, countIf(explain LIKE '%Set%') > 0
FROM (EXPLAIN SELECT count() FROM t WHERE toDateTime64(id, 6) IN (SELECT toDateTime64(k, 3) FROM s));

SELECT '-- `Array(UInt8)` against `Array(Bool)`, a cast that throws on a value the element type cannot hold';
SELECT countIf(explain LIKE '%Join%') > 0, countIf(explain LIKE '%Set%') > 0
FROM (EXPLAIN SELECT CAST([arr[1]], 'Array(UInt8)') IN (SELECT [true]) AS c FROM t);

SELECT '-- IN read on the totals row of the query';
SELECT countIf(explain LIKE '%Join%') > 0, countIf(explain LIKE '%Set%') > 0
FROM (EXPLAIN SELECT id, id + 1 IN (SELECT k FROM s) FROM t GROUP BY id WITH TOTALS);

SELECT '-- IN read on the totals row of a subquery';
SELECT countIf(explain LIKE '%Join%') > 0, countIf(explain LIKE '%Set%') > 0
FROM (EXPLAIN SELECT id, id + 1 IN (SELECT k FROM s) FROM (SELECT id FROM t GROUP BY id WITH TOTALS));

SELECT '-- IN inside LIMIT BY after ORDER BY';
SELECT countIf(explain LIKE '%Join%') > 0, countIf(explain LIKE '%Set%') > 0
FROM (EXPLAIN SELECT id FROM t ORDER BY id LIMIT 1 BY id IN (SELECT k FROM s));

SELECT '-- IN inside LIMIT AFTER and LIMIT UNTIL';
SELECT countIf(explain LIKE '%Join%') > 0, countIf(explain LIKE '%Set%') > 0
FROM (EXPLAIN SELECT id FROM t ORDER BY id LIMIT AFTER id IN (SELECT k FROM s));
SELECT countIf(explain LIKE '%Join%') > 0, countIf(explain LIKE '%Set%') > 0
FROM (EXPLAIN SELECT id FROM t ORDER BY id LIMIT UNTIL id IN (SELECT k FROM s));

SELECT '-- IN with a key that equals cannot compare';
SELECT countIf(explain LIKE '%Join%') > 0, countIf(explain LIKE '%Set%') > 0
FROM (EXPLAIN SELECT s IN (SELECT sumState(number) FROM numbers(3)) FROM (SELECT sumState(number) AS s FROM numbers(3)));

SELECT '-- IN with such a key inside a `Variant`, which counts as comparable';
SELECT countIf(explain LIKE '%Join%') > 0, countIf(explain LIKE '%Set%') > 0
FROM (EXPLAIN SELECT [s::Variant(AggregateFunction(sum, UInt64), UInt8)] IN (SELECT [sumState(number)::Variant(AggregateFunction(sum, UInt64), UInt8)] FROM numbers(3)) FROM (SELECT sumState(number) AS s FROM numbers(3)));

SELECT '-- IN read on the totals row of a view';
DROP VIEW IF EXISTS vt;
CREATE VIEW vt AS SELECT id FROM t GROUP BY id WITH TOTALS;
SELECT countIf(explain LIKE '%Join%') > 0, countIf(explain LIKE '%Set%') > 0
FROM (EXPLAIN SELECT id, id IN (SELECT k FROM s) FROM vt);

SELECT '-- IN subquery that reads a view with totals';
SELECT countIf(explain LIKE '%Join%') > 0, countIf(explain LIKE '%Set%') > 0
FROM (EXPLAIN SELECT id, id IN (SELECT id FROM vt) FROM t);
DROP VIEW vt;

SELECT '-- IN inside the projection of a correlated subquery';
SELECT countIf(explain LIKE '%JoinLogical%'), countIf(explain LIKE '%Set%') > 0
FROM (EXPLAIN keep_logical_steps = 1 SELECT id, (SELECT v IN (SELECT k FROM s) FROM w WHERE w.k = t.id) FROM t);

SELECT '-- IN subquery whose plan a distributed plan cannot run on a worker, here the trivial count';
SELECT countIf(explain LIKE '%Join%') > 0, countIf(explain LIKE '%Set%') > 0
FROM (EXPLAIN SELECT count() FROM t WHERE id IN (SELECT toUInt8(count()) FROM s)
    SETTINGS make_distributed_plan = 1, enable_cascades_optimizer = 0, distributed_plan_execute_locally = 1,
        distributed_plan_fallback_to_local_execution = 0, enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0,
        max_rows_to_group_by = 0, optimize_trivial_count_query = 1);
SELECT count() FROM t WHERE id IN (SELECT toUInt8(count()) FROM s)
SETTINGS make_distributed_plan = 1, enable_cascades_optimizer = 0, distributed_plan_execute_locally = 1,
    distributed_plan_fallback_to_local_execution = 0, enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0,
    max_rows_to_group_by = 0, optimize_trivial_count_query = 1;

DROP TABLE t;
DROP TABLE s;
DROP TABLE w;
