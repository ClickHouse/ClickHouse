-- If only some of the parts have uniq statistics of a column, e.g. because the others leave them out for long strings,
-- the number of distinct values is the number the sketches count plus the number assumed for the other parts. This is
-- visible in the selectivity of a join by the column: 1 / the larger number of distinct values of the two sides.

SET allow_statistics = 1;
SET use_statistics = 1;
SET materialize_statistics_on_insert = 1;
SET enable_analyzer = 1;
SET enable_parallel_replicas = 0;
SET query_plan_optimize_join_order_limit = 10;
SET query_plan_optimize_join_order_randomize = 0;
-- The estimates of a join are shown only in the pretty format.
SET explain_query_plan_default = 'pretty';

DROP TABLE IF EXISTS t_partial_uniq;
DROP TABLE IF EXISTS t_partial_uniq_small;

-- `auto_statistics_types` and `materialize_statistics_on_*` are randomized by the test harness, so pin them.
CREATE TABLE t_partial_uniq
(
    s String
)
ENGINE = MergeTree
ORDER BY tuple()
SETTINGS
    auto_statistics_types = 'basic, uniq_v2',
    auto_statistics_assume_strings_distinct_min_avg_length = 100,
    materialize_statistics_on_merge = 1;

CREATE TABLE t_partial_uniq_small AS t_partial_uniq;

SYSTEM STOP MERGES t_partial_uniq;

-- 5000 distinct long strings, and 5000 rows of 10 short strings.
INSERT INTO t_partial_uniq SELECT toString(number) || repeat('x', 150) FROM numbers(5000);
INSERT INTO t_partial_uniq SELECT toString(number % 10) FROM numbers(5000);

-- 100 distinct short strings, counted.
INSERT INTO t_partial_uniq_small SELECT toString(number) FROM numbers(100);

SELECT 'parts';
SELECT column, statistics, estimates.cardinality
FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_partial_uniq' AND active
ORDER BY name, column;

-- 10 counted and 5000 assumed distinct values.
SELECT 'counted and assumed';
SELECT extract(explain, 'Selectivity: .*')
FROM (EXPLAIN actions = 1 SELECT count() FROM t_partial_uniq AS b, t_partial_uniq_small AS s WHERE b.s = s.s)
WHERE explain LIKE '%Selectivity:%';

-- The values of the long strings are shorter than 200 bytes on average: only the sketch counts, and the number of
-- distinct values of `t_partial_uniq_small` is the larger one.
ALTER TABLE t_partial_uniq MODIFY SETTING auto_statistics_assume_strings_distinct_min_avg_length = 200;

SELECT 'counted only';
SELECT extract(explain, 'Selectivity: .*')
FROM (EXPLAIN actions = 1 SELECT count() FROM t_partial_uniq AS b, t_partial_uniq_small AS s WHERE b.s = s.s)
WHERE explain LIKE '%Selectivity:%';

DROP TABLE t_partial_uniq;
DROP TABLE t_partial_uniq_small;
