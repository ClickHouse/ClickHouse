-- Two equal definitions of a CTE are merged into one automatic materialization only if the result of the CTE
-- is deterministic. `arrayReduce`, `arrayReduceInRanges` and `initializeAggregation` name an aggregate function in
-- a string argument: in the query of a view, they are non-deterministic if the aggregate function is (`groupArraySample`).
-- A `GROUP BY` that may be done in order (`optimize_aggregation_in_order`) is inlined also when only the outer query
-- enables it, as the plans are optimized with the settings of the outer query.

SET enable_analyzer = 1;
-- With parallel replicas, CTEs are not materialized automatically.
SET enable_parallel_replicas = 0;
SET enable_automatic_cte_materialization = 1;
SET optimize_aggregation_in_order = 0;

SELECT 'arrayReduce with groupArraySample in a view';
SELECT count() FROM
(
    EXPLAIN
    WITH x AS (SELECT any(r) AS r FROM view(SELECT arrayReduce('groupArraySample(10)', range(10000)) AS r))
    SELECT a.r = b.r
    FROM x AS a
    CROSS JOIN
    (
        WITH x AS (SELECT any(r) AS r FROM view(SELECT arrayReduce('groupArraySample(10)', range(10000)) AS r))
        SELECT * FROM x
    ) AS b
)
WHERE explain LIKE '%MaterializingCTE %';

SELECT 'arrayReduceInRanges with groupArraySample in a view';
SELECT count() FROM
(
    EXPLAIN
    WITH x AS (SELECT any(r) AS r FROM view(SELECT arrayReduceInRanges('groupArraySample(10)', [(1, 10000)], range(10000)) AS r))
    SELECT a.r = b.r
    FROM x AS a
    CROSS JOIN
    (
        WITH x AS (SELECT any(r) AS r FROM view(SELECT arrayReduceInRanges('groupArraySample(10)', [(1, 10000)], range(10000)) AS r))
        SELECT * FROM x
    ) AS b
)
WHERE explain LIKE '%MaterializingCTE %';

SELECT 'initializeAggregation with groupArraySampleState in a view';
SELECT count() FROM
(
    EXPLAIN
    WITH x AS (SELECT any(r) AS r FROM view(SELECT finalizeAggregation(initializeAggregation('groupArraySampleState(10)', number)) AS r FROM numbers(10000)))
    SELECT a.r = b.r
    FROM x AS a
    CROSS JOIN
    (
        WITH x AS (SELECT any(r) AS r FROM view(SELECT finalizeAggregation(initializeAggregation('groupArraySampleState(10)', number)) AS r FROM numbers(10000)))
        SELECT * FROM x
    ) AS b
)
WHERE explain LIKE '%MaterializingCTE %';

SELECT 'arrayReduce with a deterministic aggregate function in a view is merged';
SELECT count() > 0 FROM
(
    EXPLAIN
    WITH x AS (SELECT any(r) AS r FROM view(SELECT arrayReduce('sum', range(10000)) AS r))
    SELECT a.r = b.r
    FROM x AS a
    CROSS JOIN
    (
        WITH x AS (SELECT any(r) AS r FROM view(SELECT arrayReduce('sum', range(10000)) AS r))
        SELECT * FROM x
    ) AS b
)
WHERE explain LIKE '%MaterializingCTE %';

SELECT 'aggregation in order enabled only by the outer query';
DROP TABLE IF EXISTS src_06251;
CREATE TABLE src_06251 (n UInt64) ENGINE = MergeTree ORDER BY n;
INSERT INTO src_06251 SELECT number FROM numbers(1000);

SELECT count() FROM
(
    EXPLAIN
    WITH t AS (SELECT n, count() AS c FROM src_06251 GROUP BY n SETTINGS optimize_aggregation_in_order = 0)
    SELECT a.c FROM t AS a CROSS JOIN t AS b
    SETTINGS optimize_aggregation_in_order = 1
)
WHERE explain LIKE '%MaterializingCTE %';

SELECT 'aggregation in order disabled everywhere';
SELECT count() > 0 FROM
(
    EXPLAIN
    WITH t AS (SELECT n, count() AS c FROM src_06251 GROUP BY n SETTINGS optimize_aggregation_in_order = 0)
    SELECT a.c FROM t AS a CROSS JOIN t AS b
)
WHERE explain LIKE '%MaterializingCTE %';

DROP TABLE src_06251;
