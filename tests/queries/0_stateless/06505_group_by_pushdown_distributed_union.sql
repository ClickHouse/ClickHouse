-- Tags: distributed

-- GROUP BY pushdown into UNION ALL branches over Distributed tables.
-- https://github.com/ClickHouse/ClickHouse/issues/10710

DROP TABLE IF EXISTS t1_06505;
DROP TABLE IF EXISTS t2_06505;
DROP TABLE IF EXISTS d1_06505;
DROP TABLE IF EXISTS d2_06505;

CREATE TABLE t1_06505 (x UInt64, y UInt64, z String) ENGINE = MergeTree ORDER BY x;
CREATE TABLE t2_06505 (x UInt64, y UInt64, z String) ENGINE = MergeTree ORDER BY x;
CREATE TABLE d1_06505 AS t1_06505 ENGINE = Distributed(test_cluster_two_shards_localhost, currentDatabase(), t1_06505);
CREATE TABLE d2_06505 AS t2_06505 ENGINE = Distributed(test_cluster_two_shards_localhost, currentDatabase(), t2_06505);

INSERT INTO t1_06505 SELECT number % 100, number, toString(number) FROM numbers(10000);
INSERT INTO t2_06505 SELECT number % 100, number * 2, toString(number) FROM numbers(10000);

-- Correctness: results with the optimization enabled must match results with it disabled.
-- The reference file pins both outputs; they must be identical row by row.

SELECT 'on';
SELECT x, avg(y), sum(y), count(), min(y), max(y) FROM (
    SELECT x, y FROM d1_06505 UNION ALL SELECT x, y FROM d2_06505
) GROUP BY x ORDER BY x LIMIT 5
SETTINGS optimize_group_by_pushdown_over_union = 1;

SELECT 'off';
SELECT x, avg(y), sum(y), count(), min(y), max(y) FROM (
    SELECT x, y FROM d1_06505 UNION ALL SELECT x, y FROM d2_06505
) GROUP BY x ORDER BY x LIMIT 5
SETTINGS optimize_group_by_pushdown_over_union = 0;

-- Pushdown visibility: the rewritten tree must contain -State inside the union branches
-- and -Merge outside.
SELECT countIf(explain LIKE '%avgState%') >= 2 AND countIf(explain LIKE '%avgMerge%') >= 1
FROM (EXPLAIN QUERY TREE SELECT x, avg(y) FROM (
    SELECT x, y FROM d1_06505 UNION ALL SELECT x, y FROM d2_06505
) GROUP BY x)
SETTINGS optimize_group_by_pushdown_over_union = 1, group_by_use_nulls = 0, distributed_group_by_no_merge = 0, max_rows_to_group_by = 0;

-- No pushdown when disabled.
SELECT countIf(explain LIKE '%avgState%') = 0
FROM (EXPLAIN QUERY TREE SELECT x, avg(y) FROM (
    SELECT x, y FROM d1_06505 UNION ALL SELECT x, y FROM d2_06505
) GROUP BY x)
SETTINGS optimize_group_by_pushdown_over_union = 0;

-- HAVING and ORDER BY over aggregates keep working.
SELECT 'having';
SELECT x, avg(y) AS a FROM (
    SELECT x, y FROM d1_06505 UNION ALL SELECT x, y FROM d2_06505
) GROUP BY x HAVING a > 5000 ORDER BY a DESC LIMIT 3
SETTINGS optimize_group_by_pushdown_over_union = 1;

SELECT 'having_off';
SELECT x, avg(y) AS a FROM (
    SELECT x, y FROM d1_06505 UNION ALL SELECT x, y FROM d2_06505
) GROUP BY x HAVING a > 5000 ORDER BY a DESC LIMIT 3
SETTINGS optimize_group_by_pushdown_over_union = 0;

-- Combinators.
SELECT 'combinators';
SELECT x, avgIf(y, y % 2 = 0), quantile(0.9)(y), uniqExact(z) FROM (
    SELECT x, y, z FROM d1_06505 UNION ALL SELECT x, y, z FROM d2_06505
) GROUP BY x ORDER BY x LIMIT 3
SETTINGS optimize_group_by_pushdown_over_union = 1;

SELECT 'combinators_off';
SELECT x, avgIf(y, y % 2 = 0), quantile(0.9)(y), uniqExact(z) FROM (
    SELECT x, y, z FROM d1_06505 UNION ALL SELECT x, y, z FROM d2_06505
) GROUP BY x ORDER BY x LIMIT 3
SETTINGS optimize_group_by_pushdown_over_union = 0;

-- Single subquery over one distributed table.
SELECT 'single';
SELECT x, avg(y) FROM (SELECT x, y FROM d1_06505) GROUP BY x ORDER BY x LIMIT 3
SETTINGS optimize_group_by_pushdown_over_union = 1;

SELECT 'single_off';
SELECT x, avg(y) FROM (SELECT x, y FROM d1_06505) GROUP BY x ORDER BY x LIMIT 3
SETTINGS optimize_group_by_pushdown_over_union = 0;

-- Negative shapes: no pushdown, but results must stay correct.
-- Arm with its own GROUP BY.
SELECT 'neg_own_groupby';
SELECT x, sum(c) FROM (
    SELECT x, count() AS c FROM d1_06505 GROUP BY x
    UNION ALL
    SELECT x, count() AS c FROM d2_06505 GROUP BY x
) GROUP BY x ORDER BY x LIMIT 3
SETTINGS optimize_group_by_pushdown_over_union = 1;

SELECT 'neg_own_groupby_off';
SELECT x, sum(c) FROM (
    SELECT x, count() AS c FROM d1_06505 GROUP BY x
    UNION ALL
    SELECT x, count() AS c FROM d2_06505 GROUP BY x
) GROUP BY x ORDER BY x LIMIT 3
SETTINGS optimize_group_by_pushdown_over_union = 0;

-- Arm with LIMIT.
SELECT 'neg_limit';
SELECT x, avg(y) FROM (
    SELECT x, y FROM d1_06505 LIMIT 1000 UNION ALL SELECT x, y FROM d2_06505
) GROUP BY x ORDER BY x LIMIT 3
SETTINGS optimize_group_by_pushdown_over_union = 1;

SELECT 'neg_limit_off';
SELECT x, avg(y) FROM (
    SELECT x, y FROM d1_06505 LIMIT 1000 UNION ALL SELECT x, y FROM d2_06505
) GROUP BY x ORDER BY x LIMIT 3
SETTINGS optimize_group_by_pushdown_over_union = 0;

-- Global aggregation without keys.
SELECT 'global';
SELECT avg(y), count() FROM (
    SELECT y FROM d1_06505 UNION ALL SELECT y FROM d2_06505
)
SETTINGS optimize_group_by_pushdown_over_union = 1;

SELECT 'global_off';
SELECT avg(y), count() FROM (
    SELECT y FROM d1_06505 UNION ALL SELECT y FROM d2_06505
)
SETTINGS optimize_group_by_pushdown_over_union = 0;

DROP TABLE d1_06505;
DROP TABLE d2_06505;
DROP TABLE t1_06505;
DROP TABLE t2_06505;
