-- With `auto_statistics_assume_strings_distinct_min_avg_length`, the estimator assumes that the non-NULL values of a
-- `String` column without uniq statistics are distinct if `basic` statistics show them to be long enough on average. This
-- is visible in the selectivity of a join by the column: 1 / the larger number of distinct values of the two sides.

SET allow_statistics = 1;
SET use_statistics = 1;
SET materialize_statistics_on_insert = 1;
SET enable_analyzer = 1;
SET enable_parallel_replicas = 0;
SET query_plan_optimize_join_order_limit = 10;
SET query_plan_optimize_join_order_randomize = 0;
-- The estimates of a join are shown only in the pretty format.
SET explain_query_plan_default = 'pretty';

DROP TABLE IF EXISTS t_long_strings_big;
DROP TABLE IF EXISTS t_long_strings_small;
DROP TABLE IF EXISTS t_long_strings_partial;

-- `auto_statistics_types` is randomized by the test harness, so it is pinned: `basic` without uniq.
CREATE TABLE t_long_strings_big
(
    s String,                    -- distinct values of about 154 bytes
    ns Nullable(String),         -- the same with every second value NULL
    lc LowCardinality(String),   -- excluded
    short String,                -- distinct values of about 4 bytes
    counted String STATISTICS(uniq_v2) -- 10 distinct values of about 151 bytes, counted
)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS auto_statistics_types = 'basic', auto_statistics_assume_strings_distinct_min_avg_length = 0;

-- Without an engine, the settings are copied too.
CREATE TABLE t_long_strings_small AS t_long_strings_big;

INSERT INTO t_long_strings_big
SELECT
    toString(number) || repeat('x', 150) AS v,
    if(number % 2 = 0, NULL, v),
    v,
    toString(number),
    toString(number % 10) || repeat('x', 150)
FROM numbers(10000);

INSERT INTO t_long_strings_small SELECT * FROM t_long_strings_big WHERE toUInt64(short) < 1000;

-- Without uniq statistics the number of distinct values is a tenth of the rows: 1000 and 100.
SELECT 'not assumed';
SELECT column, extract(explain, 'Selectivity: .*')
FROM
(
    SELECT 's' AS column, explain FROM (EXPLAIN actions = 1 SELECT count() FROM t_long_strings_big AS b, t_long_strings_small AS s WHERE b.s = s.s)
    UNION ALL
    SELECT 'ns' AS column, explain FROM (EXPLAIN actions = 1 SELECT count() FROM t_long_strings_big AS b, t_long_strings_small AS s WHERE b.ns = s.ns)
)
WHERE explain LIKE '%Selectivity:%'
ORDER BY column;

ALTER TABLE t_long_strings_big MODIFY SETTING auto_statistics_assume_strings_distinct_min_avg_length = 100;
ALTER TABLE t_long_strings_small MODIFY SETTING auto_statistics_assume_strings_distinct_min_avg_length = 100;

-- `s`: 10000 and 1000 distinct values. `ns`: the non-NULL values, 5000 and 500.
-- `lc` is `LowCardinality`, `short` is too short and `counted` has its number of distinct values counted: 10.
SELECT 'assumed';
SELECT column, extract(explain, 'Selectivity: .*')
FROM
(
    SELECT 's' AS column, explain FROM (EXPLAIN actions = 1 SELECT count() FROM t_long_strings_big AS b, t_long_strings_small AS s WHERE b.s = s.s)
    UNION ALL
    SELECT 'ns' AS column, explain FROM (EXPLAIN actions = 1 SELECT count() FROM t_long_strings_big AS b, t_long_strings_small AS s WHERE b.ns = s.ns)
    UNION ALL
    SELECT 'lc' AS column, explain FROM (EXPLAIN actions = 1 SELECT count() FROM t_long_strings_big AS b, t_long_strings_small AS s WHERE b.lc = s.lc)
    UNION ALL
    SELECT 'short' AS column, explain FROM (EXPLAIN actions = 1 SELECT count() FROM t_long_strings_big AS b, t_long_strings_small AS s WHERE b.short = s.short)
    UNION ALL
    SELECT 'counted' AS column, explain FROM (EXPLAIN actions = 1 SELECT count() FROM t_long_strings_big AS b, t_long_strings_small AS s WHERE b.counted = s.counted)
)
WHERE explain LIKE '%Selectivity:%'
ORDER BY column;

-- The values of `s` are shorter than 200 bytes on average.
ALTER TABLE t_long_strings_big MODIFY SETTING auto_statistics_assume_strings_distinct_min_avg_length = 200;
ALTER TABLE t_long_strings_small MODIFY SETTING auto_statistics_assume_strings_distinct_min_avg_length = 200;

SELECT 'threshold not reached';
SELECT extract(explain, 'Selectivity: .*')
FROM (EXPLAIN actions = 1 SELECT count() FROM t_long_strings_big AS b, t_long_strings_small AS s WHERE b.s = s.s)
WHERE explain LIKE '%Selectivity:%';

ALTER TABLE t_long_strings_small MODIFY SETTING auto_statistics_assume_strings_distinct_min_avg_length = 100;

-- The same rows as `t_long_strings_big`, but only the first 1000 have statistics: the other parts are inserted without.
-- Only the rows with statistics are assumed to be distinct: 1000 and, with the share of non-NULL values, 500 distinct
-- values, as many as in `t_long_strings_small`.
CREATE TABLE t_long_strings_partial AS t_long_strings_small;
SYSTEM STOP MERGES t_long_strings_partial;

INSERT INTO t_long_strings_partial SELECT * FROM t_long_strings_big WHERE toUInt64(short) < 1000;
SET materialize_statistics_on_insert = 0;
INSERT INTO t_long_strings_partial SELECT * FROM t_long_strings_big WHERE toUInt64(short) >= 1000;
SET materialize_statistics_on_insert = 1;

SELECT 'assumed, statistics of some parts';
SELECT column, extract(explain, 'Selectivity: .*')
FROM
(
    SELECT 's' AS column, explain FROM (EXPLAIN actions = 1 SELECT count() FROM t_long_strings_partial AS p, t_long_strings_small AS s WHERE p.s = s.s)
    UNION ALL
    SELECT 'ns' AS column, explain FROM (EXPLAIN actions = 1 SELECT count() FROM t_long_strings_partial AS p, t_long_strings_small AS s WHERE p.ns = s.ns)
)
WHERE explain LIKE '%Selectivity:%'
ORDER BY column;

DROP TABLE t_long_strings_big;
DROP TABLE t_long_strings_small;
DROP TABLE t_long_strings_partial;
