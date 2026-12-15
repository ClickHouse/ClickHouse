-- Two equal definitions of a CTE are merged into one automatic materialization only if the result of the CTE
-- is deterministic. `groupArraySample` without a seed draws a different sample each time, also in the query of a view.
-- A `GROUP BY` done in order of the sorting key (`optimize_aggregation_in_order`) outputs the groups as it reads,
-- so a reference reading only a prefix of the result stops early: such a CTE is inlined.

SET enable_analyzer = 1;
-- With parallel replicas, CTEs are not materialized automatically.
SET enable_parallel_replicas = 0;
SET enable_automatic_cte_materialization = 1;

SELECT 'groupArraySample without a seed';
SELECT count() FROM
(
    EXPLAIN
    WITH x AS (SELECT groupArraySample(10)(number) AS r FROM numbers(10000))
    SELECT a.r = b.r
    FROM x AS a
    CROSS JOIN
    (
        WITH x AS (SELECT groupArraySample(10)(number) AS r FROM numbers(10000))
        SELECT * FROM x
    ) AS b
)
WHERE explain LIKE '%MaterializingCTE %';

WITH x AS (SELECT groupArraySample(10)(number) AS r FROM numbers(10000))
SELECT a.r = b.r
FROM x AS a
CROSS JOIN
(
    WITH x AS (SELECT groupArraySample(10)(number) AS r FROM numbers(10000))
    SELECT * FROM x
) AS b
SETTINGS max_threads = 1;

SELECT 'groupArraySample with a combinator';
SELECT count() FROM
(
    EXPLAIN
    WITH x AS (SELECT groupArraySampleIf(10)(number, number > 0) AS r FROM numbers(10000))
    SELECT a.r = b.r
    FROM x AS a
    CROSS JOIN
    (
        WITH x AS (SELECT groupArraySampleIf(10)(number, number > 0) AS r FROM numbers(10000))
        SELECT * FROM x
    ) AS b
)
WHERE explain LIKE '%MaterializingCTE %';

SELECT 'groupArraySample with a seed is merged';
SELECT count() > 0 FROM
(
    EXPLAIN
    WITH x AS (SELECT groupArraySample(10, 1)(number) AS r FROM numbers(10000))
    SELECT a.r = b.r
    FROM x AS a
    CROSS JOIN
    (
        WITH x AS (SELECT groupArraySample(10, 1)(number) AS r FROM numbers(10000))
        SELECT * FROM x
    ) AS b
)
WHERE explain LIKE '%MaterializingCTE %';

SELECT 'groupArraySample in a view';
DROP VIEW IF EXISTS v_06191;
CREATE VIEW v_06191 AS SELECT groupArraySample(10)(number) AS r FROM numbers(10000);
SELECT count() FROM
(
    EXPLAIN
    WITH x AS (SELECT any(r) AS r FROM v_06191)
    SELECT a.r = b.r
    FROM x AS a
    CROSS JOIN
    (
        WITH x AS (SELECT any(r) AS r FROM v_06191)
        SELECT * FROM x
    ) AS b
)
WHERE explain LIKE '%MaterializingCTE %';
DROP VIEW v_06191;

SELECT 'aggregation in order';
DROP TABLE IF EXISTS src_06191;
CREATE TABLE src_06191 (n UInt64) ENGINE = MergeTree ORDER BY n;
INSERT INTO src_06191 SELECT number FROM numbers(1000);

SELECT count() FROM
(
    EXPLAIN
    WITH t AS (SELECT n, count() AS c FROM src_06191 GROUP BY n)
    SELECT a.c FROM t AS a CROSS JOIN t AS b
    SETTINGS optimize_aggregation_in_order = 1
)
WHERE explain LIKE '%MaterializingCTE %';

SELECT 'without aggregation in order';
SELECT count() > 0 FROM
(
    EXPLAIN
    WITH t AS (SELECT n, count() AS c FROM src_06191 GROUP BY n)
    SELECT a.c FROM t AS a CROSS JOIN t AS b
    SETTINGS optimize_aggregation_in_order = 0
)
WHERE explain LIKE '%MaterializingCTE %';

SELECT 'aggregation in order does not apply to a table that is not MergeTree';
SELECT count() > 0 FROM
(
    EXPLAIN
    WITH t AS (SELECT number, count() AS c FROM numbers(10) GROUP BY number)
    SELECT a.c FROM t AS a CROSS JOIN t AS b
    SETTINGS optimize_aggregation_in_order = 1
)
WHERE explain LIKE '%MaterializingCTE %';

DROP TABLE src_06191;
