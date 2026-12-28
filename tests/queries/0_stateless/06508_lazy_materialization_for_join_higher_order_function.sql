-- Lazy materialization over joins with a higher-order function above the join. A lambda is not a column a step can
-- hand over, so the function reading it is recomputed above the `LIMIT` only when the lambda can be recomputed too: a
-- lambda that captures nothing becomes a constant carrying its own function, and it answers as its body does. A body
-- that draws a random value does not answer the same twice, and a stateful function answers for the rows around it,
-- which above the `LIMIT` are no longer the same rows, so those two are computed where the plan computes them and
-- cross the `LIMIT` as columns. `query_plan_lazy_materialization_for_join` (src/Core/Settings.cpp) reads the columns
-- only for the rows that survive the `LIMIT` and must not change the result, so every query is printed with the
-- setting on and off and the two blocks are the same. The plans say where each value is computed: the input of a
-- recomputed function is read a second time above the `LIMIT` and is listed as lazily read, the input of a function
-- that crosses as a column is not read a second time at all.

SET query_plan_optimize_lazy_materialization = 1;
SET query_plan_max_limit_for_lazy_materialization = 100;
-- Pinned so that the join keeps the order it is written in.
SET enable_join_runtime_filters = 0;
SET query_plan_join_swap_table = 0;
SET query_plan_optimize_join_order_limit = 0;
SET enable_parallel_replicas = 0;

DROP TABLE IF EXISTS mapped;
DROP TABLE IF EXISTS side;

CREATE TABLE mapped (k UInt64, heavy String, arr Array(UInt64)) ENGINE = MergeTree ORDER BY k;
CREATE TABLE side (k UInt64, rheavy String) ENGINE = MergeTree ORDER BY k;

INSERT INTO mapped SELECT number, concat('m', toString(number)), [number, number + 1] FROM numbers(20);
INSERT INTO side SELECT number, concat('s', toString(number)) FROM numbers(10);

SELECT '-- a lambda that captures nothing and answers the same twice: recomputed above the LIMIT';
SELECT mp.k, mp.m FROM (SELECT k, arrayMap(x -> x * 2, arr) AS m FROM mapped) AS mp
INNER JOIN side ON mp.k = side.k ORDER BY mp.k LIMIT 5 SETTINGS query_plan_lazy_materialization_for_join = 1;
SELECT mp.k, mp.m FROM (SELECT k, arrayMap(x -> x * 2, arr) AS m FROM mapped) AS mp
INNER JOIN side ON mp.k = side.k ORDER BY mp.k LIMIT 5 SETTINGS query_plan_lazy_materialization_for_join = 0;
SELECT '-- its input is read a second time above the LIMIT, for the five rows the LIMIT keeps: 1';
SELECT countIf(explain LIKE '%Lazily read columns: arr%') FROM (
    EXPLAIN actions = 1 SELECT mp.k, mp.m FROM (SELECT k, arrayMap(x -> x * 2, arr) AS m FROM mapped) AS mp
    INNER JOIN side ON mp.k = side.k ORDER BY mp.k LIMIT 5 SETTINGS query_plan_lazy_materialization_for_join = 1);

SELECT '-- the same query with a lambda whose body draws a random value: computed where the plan computes it';
-- `randConstant` is drawn once per query, so the lambda is still folded into a constant, but into one that is not
-- deterministic. Multiplying the draw by zero leaves the mapped element equal to the element itself, so the rows do
-- not depend on the draw; what the draw decides is where the mapping is computed, which the plan below says.
SELECT mp.k, mp.m FROM (SELECT k, arrayMap(x -> x + randConstant(x) * 0, arr) AS m FROM mapped) AS mp
INNER JOIN side ON mp.k = side.k ORDER BY mp.k LIMIT 5 SETTINGS query_plan_lazy_materialization_for_join = 1;
SELECT mp.k, mp.m FROM (SELECT k, arrayMap(x -> x + randConstant(x) * 0, arr) AS m FROM mapped) AS mp
INNER JOIN side ON mp.k = side.k ORDER BY mp.k LIMIT 5 SETTINGS query_plan_lazy_materialization_for_join = 0;
SELECT '-- its input is not read a second time: 0, where the deterministic lambda above gives 1';
SELECT countIf(explain LIKE '%Lazily read columns%') FROM (
    EXPLAIN actions = 1 SELECT mp.k, mp.m FROM (SELECT k, arrayMap(x -> x + randConstant(x) * 0, arr) AS m FROM mapped) AS mp
    INNER JOIN side ON mp.k = side.k ORDER BY mp.k LIMIT 5 SETTINGS query_plan_lazy_materialization_for_join = 1);

SELECT '-- a stateful function below the join: computed where the plan computes it';
-- `timeSeriesTagsToGroup` hands out the group of a tag set from a collector it fills as the rows go by, so which
-- group a row gets depends on the rows before it; `timeSeriesGroupToTags` reads the tag set of a group back. Both are
-- deterministic in the scope of the query and have no observable side effects, so `isStateful` is the one property
-- that stops the pair from being recomputed above the `LIMIT`. The same subquery with `map()`, which differs only in
-- that property, is recomputed, which is what the second plan count below says.
SELECT mp.k, mp.tags FROM (SELECT k, timeSeriesGroupToTags(timeSeriesTagsToGroup([('env', heavy)])) AS tags FROM mapped) AS mp
INNER JOIN side ON mp.k = side.k ORDER BY mp.k LIMIT 5 SETTINGS query_plan_lazy_materialization_for_join = 1;
SELECT mp.k, mp.tags FROM (SELECT k, timeSeriesGroupToTags(timeSeriesTagsToGroup([('env', heavy)])) AS tags FROM mapped) AS mp
INNER JOIN side ON mp.k = side.k ORDER BY mp.k LIMIT 5 SETTINGS query_plan_lazy_materialization_for_join = 0;
SELECT '-- nothing is read a second time: 0, where the same subquery with map() instead gives 1';
SELECT countIf(explain LIKE '%Lazily read columns%') FROM (
    EXPLAIN actions = 1 SELECT mp.k, mp.tags FROM (SELECT k, timeSeriesGroupToTags(timeSeriesTagsToGroup([('env', heavy)])) AS tags FROM mapped) AS mp
    INNER JOIN side ON mp.k = side.k ORDER BY mp.k LIMIT 5 SETTINGS query_plan_lazy_materialization_for_join = 1);
SELECT countIf(explain LIKE '%Lazily read columns: heavy%') FROM (
    EXPLAIN actions = 1 SELECT mp.k, mp.tags FROM (SELECT k, map('env', heavy) AS tags FROM mapped) AS mp
    INNER JOIN side ON mp.k = side.k ORDER BY mp.k LIMIT 5 SETTINGS query_plan_lazy_materialization_for_join = 1);

DROP TABLE mapped;
DROP TABLE side;
