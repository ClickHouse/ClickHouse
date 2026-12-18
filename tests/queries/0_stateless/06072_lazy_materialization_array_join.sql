-- Lazy materialization on one table goes through `ARRAY JOIN`: the step stays before the `LIMIT`, it repeats the row index
-- with the other columns, and the lazy read gives the repeated rows the same values. Each query is compared with lazy
-- materialization off, and the plan shows whether columns are read lazily.

SET query_plan_optimize_lazy_materialization = 1;
SET query_plan_max_limit_for_lazy_materialization = 10;
SET enable_parallel_replicas = 0;

DROP TABLE IF EXISTS t_aj;
CREATE TABLE t_aj (id UInt64, arr Array(UInt32), arr2 Array(String), s String, heavy String)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 64;
INSERT INTO t_aj SELECT number, range(number % 4), arrayMap(x -> toString(x * number), range(number % 4)), toString(number % 7),
    repeat(toString(number), 50) FROM numbers(5000);

SELECT '-- ARRAY JOIN with an alias, sorted by the element';
SELECT count(), sum(id), sum(e), sum(cityHash64(heavy)) FROM (SELECT id, e, heavy FROM t_aj ARRAY JOIN arr AS e ORDER BY e DESC, id LIMIT 10);
SELECT count(), sum(id), sum(e), sum(cityHash64(heavy)) FROM (SELECT id, e, heavy FROM t_aj ARRAY JOIN arr AS e ORDER BY e DESC, id LIMIT 10)
SETTINGS query_plan_optimize_lazy_materialization = 0;
SELECT countIf(explain LIKE '%Lazily read columns:%heavy%') FROM (EXPLAIN actions = 1 SELECT id, e, heavy FROM t_aj ARRAY JOIN arr AS e ORDER BY e DESC, id LIMIT 10);

SELECT '-- ARRAY JOIN without an alias, with an offset';
SELECT count(), sum(id), sum(arr), sum(cityHash64(heavy)) FROM (SELECT id, arr, heavy FROM t_aj ARRAY JOIN arr ORDER BY arr DESC, id LIMIT 4, 6);
SELECT count(), sum(id), sum(arr), sum(cityHash64(heavy)) FROM (SELECT id, arr, heavy FROM t_aj ARRAY JOIN arr ORDER BY arr DESC, id LIMIT 4, 6)
SETTINGS query_plan_optimize_lazy_materialization = 0;
SELECT countIf(explain LIKE '%Lazily read columns:%heavy%') FROM (EXPLAIN actions = 1 SELECT id, arr, heavy FROM t_aj ARRAY JOIN arr ORDER BY arr DESC, id LIMIT 4, 6);

SELECT '-- LEFT ARRAY JOIN: a row with an empty array gives one row, and the array is in the result too';
SELECT count(), sum(id), sum(e), sum(cityHash64(arr)), sum(cityHash64(heavy)) FROM (
    SELECT id, e, arr, heavy FROM t_aj LEFT ARRAY JOIN arr AS e ORDER BY e, id DESC LIMIT 10);
SELECT count(), sum(id), sum(e), sum(cityHash64(arr)), sum(cityHash64(heavy)) FROM (
    SELECT id, e, arr, heavy FROM t_aj LEFT ARRAY JOIN arr AS e ORDER BY e, id DESC LIMIT 10)
SETTINGS query_plan_optimize_lazy_materialization = 0;
SELECT countIf(explain LIKE '%Lazily read columns:%heavy%') FROM (
    EXPLAIN actions = 1 SELECT id, e, arr, heavy FROM t_aj LEFT ARRAY JOIN arr AS e ORDER BY e, id DESC LIMIT 10);

SELECT '-- two arrays';
SELECT count(), sum(id), sum(e), sum(cityHash64(e2)), sum(cityHash64(heavy)) FROM (
    SELECT id, e, e2, heavy FROM t_aj ARRAY JOIN arr AS e, arr2 AS e2 ORDER BY e2 DESC, id LIMIT 10);
SELECT count(), sum(id), sum(e), sum(cityHash64(e2)), sum(cityHash64(heavy)) FROM (
    SELECT id, e, e2, heavy FROM t_aj ARRAY JOIN arr AS e, arr2 AS e2 ORDER BY e2 DESC, id LIMIT 10)
SETTINGS query_plan_optimize_lazy_materialization = 0;
SELECT countIf(explain LIKE '%Lazily read columns:%heavy%') FROM (
    EXPLAIN actions = 1 SELECT id, e, e2, heavy FROM t_aj ARRAY JOIN arr AS e, arr2 AS e2 ORDER BY e2 DESC, id LIMIT 10);

SELECT '-- a filter on the element, and an expression of a lazy column and the element after the ARRAY JOIN';
SELECT count(), sum(id), sum(cityHash64(x)) FROM (
    SELECT id, concat(heavy, toString(e)) AS x FROM t_aj ARRAY JOIN arr AS e WHERE e = 2 ORDER BY s, id LIMIT 10);
SELECT count(), sum(id), sum(cityHash64(x)) FROM (
    SELECT id, concat(heavy, toString(e)) AS x FROM t_aj ARRAY JOIN arr AS e WHERE e = 2 ORDER BY s, id LIMIT 10)
SETTINGS query_plan_optimize_lazy_materialization = 0;
SELECT countIf(explain LIKE '%Lazily read columns:%heavy%') FROM (
    EXPLAIN actions = 1 SELECT id, concat(heavy, toString(e)) AS x FROM t_aj ARRAY JOIN arr AS e WHERE e = 2 ORDER BY s, id LIMIT 10);

SELECT '-- the sort does not read a joined column, so it can go below the ARRAY JOIN';
SELECT count(), sum(id), sum(e), sum(cityHash64(heavy)) FROM (SELECT id, e, heavy FROM t_aj ARRAY JOIN arr AS e ORDER BY id DESC, e LIMIT 10);
SELECT count(), sum(id), sum(e), sum(cityHash64(heavy)) FROM (SELECT id, e, heavy FROM t_aj ARRAY JOIN arr AS e ORDER BY id DESC, e LIMIT 10)
SETTINGS query_plan_optimize_lazy_materialization = 0;

SELECT '-- LIMIT WITH TIES';
SELECT count(), sum(id), sum(e), sum(cityHash64(heavy)) FROM (SELECT id, e, heavy FROM t_aj ARRAY JOIN arr AS e ORDER BY e DESC LIMIT 3 WITH TIES);
SELECT count(), sum(id), sum(e), sum(cityHash64(heavy)) FROM (SELECT id, e, heavy FROM t_aj ARRAY JOIN arr AS e ORDER BY e DESC LIMIT 3 WITH TIES)
SETTINGS query_plan_optimize_lazy_materialization = 0;
SELECT countIf(explain LIKE '%Lazily read columns:%heavy%') FROM (EXPLAIN actions = 1 SELECT id, e, heavy FROM t_aj ARRAY JOIN arr AS e ORDER BY e DESC LIMIT 3 WITH TIES);

SELECT '-- the arrayJoin function, planned as an ARRAY JOIN step';
SELECT count(), sum(id), sum(e), sum(cityHash64(heavy)) FROM (SELECT id, arrayJoin(arr) AS e, heavy FROM t_aj ORDER BY e DESC, id LIMIT 10);
SELECT count(), sum(id), sum(e), sum(cityHash64(heavy)) FROM (SELECT id, arrayJoin(arr) AS e, heavy FROM t_aj ORDER BY e DESC, id LIMIT 10)
SETTINGS query_plan_optimize_lazy_materialization = 0;
SELECT countIf(explain LIKE '%Lazily read columns:%heavy%') FROM (EXPLAIN actions = 1 SELECT id, arrayJoin(arr) AS e, heavy FROM t_aj ORDER BY e DESC, id LIMIT 10)
SETTINGS query_plan_lower_array_join_function = 1;

SELECT '-- the arrayJoin function in an expression: no lazy read';
-- The function changes the number of rows of the expression, and the lazy half of the expression runs after the `LIMIT`.
SELECT count(), sum(id), sum(e), sum(cityHash64(heavy)) FROM (SELECT id, arrayJoin(arr) AS e, heavy FROM t_aj ORDER BY e DESC, id LIMIT 10)
SETTINGS query_plan_lower_array_join_function = 0;
SELECT countIf(explain LIKE '%Lazily read columns:%') FROM (EXPLAIN actions = 1 SELECT id, arrayJoin(arr) AS e, heavy FROM t_aj ORDER BY e DESC, id LIMIT 10)
SETTINGS query_plan_lower_array_join_function = 0;

DROP TABLE t_aj;
