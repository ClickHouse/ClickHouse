-- An automatically materialized CTE evaluates the expressions after its aggregation for all rows of the aggregation
-- result, while an inlined reference evaluates them only for the rows it reads (a prefix under `LIMIT`, or the rows
-- that pass a filter pushed down into the subquery). So a CTE that evaluates an expression after the aggregation
-- that can throw is inlined, and keeps the result of the query the same as without automatic materialization.

SET enable_analyzer = 1;
SET enable_parallel_replicas = 0;
SET enable_materialized_cte = 0;

SELECT '-- prefix of the aggregation result';
WITH t AS
(
    SELECT intDiv(1, 1 - toInt64(number)) AS s
    FROM numbers(2)
    GROUP BY number
    ORDER BY number
)
SELECT s FROM t LIMIT 1
UNION ALL
SELECT s FROM t LIMIT 1
SETTINGS max_block_size = 1, max_threads = 1, exact_rows_before_limit = 0;

SELECT '-- filter of a reference above an expression of an aggregate';
WITH t AS
(
    SELECT sum(number) AS s, intDiv(1, s) AS v
    FROM numbers(2)
    GROUP BY number
)
SELECT * FROM
(
    SELECT v FROM t WHERE s > 0
    UNION ALL
    SELECT s FROM t WHERE s = 0
)
ORDER BY 1;

SELECT '-- the same is inlined';
SELECT countIf(explain LIKE '%Materializing CTE%') FROM
(
    EXPLAIN
    WITH t AS (SELECT sum(number) AS s, intDiv(1, s) AS v FROM numbers(2) GROUP BY number)
    SELECT v FROM t WHERE s > 0
    UNION ALL
    SELECT s FROM t WHERE s = 0
);

SELECT '-- keys, aggregates and expressions that cannot throw stay materialized';
SELECT countIf(explain LIKE '%Materializing CTE%') FROM
(
    EXPLAIN
    WITH t AS
    (
        SELECT number % 7 AS k, count() AS c, sum(number) / c AS avg, if(c > 1, c - 1, 0) AS c1
        FROM numbers(100)
        GROUP BY k
        HAVING c > 1 AND k != 3
        ORDER BY c DESC, k
        LIMIT 3
    )
    SELECT * FROM t AS a INNER JOIN t AS b USING (k)
);

SELECT '-- a comparison of `Decimal` values is inlined, as it may rescale them';
SELECT countIf(explain LIKE '%Materializing CTE%') FROM
(
    EXPLAIN
    WITH t AS (SELECT number % 7 AS k, sum(toDecimal64(number, 2)) AS s, s > 1 AS b FROM numbers(100) GROUP BY k)
    SELECT * FROM t AS a INNER JOIN t AS b USING (k)
);
