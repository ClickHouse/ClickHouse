-- Automatic CTE materialization must not change the result of the query, nor make it do more work.

SET enable_analyzer = 1;
-- With parallel replicas, CTEs are not materialized automatically.
SET enable_parallel_replicas = 0;
SET enable_materialized_cte = 0;
SET enable_automatic_cte_materialization = 1;
SET serialize_query_plan = 0;

SELECT '-- an unused aggregate is not calculated when the CTE is ordered by another column';
WITH t AS
(
    SELECT number, sum(toUInt64(concat(toString(number), 'x'))) AS unused
    FROM numbers(3)
    GROUP BY number
    ORDER BY number
)
SELECT a.number
FROM t AS a INNER JOIN t AS b USING (number)
ORDER BY a.number;

SELECT '-- the same with LIMIT BY and HAVING of another column';
WITH t AS
(
    SELECT number, sum(toUInt64(concat(toString(number), 'x'))) AS unused
    FROM numbers(3)
    GROUP BY number
    HAVING number < 10
    ORDER BY number
    LIMIT 1 BY number
)
SELECT a.number
FROM t AS a INNER JOIN t AS b USING (number)
ORDER BY a.number;

SELECT '-- a column used by ORDER BY is calculated anyway, so the CTE stays materialized';
SELECT countIf(explain LIKE '%Materializing CTE%') FROM (EXPLAIN
WITH t AS (SELECT number % 2 AS k, sum(number) AS s FROM numbers(10) GROUP BY k ORDER BY s)
SELECT a.k FROM t AS a INNER JOIN t AS b USING (k));

SELECT '-- the same for a column used by another column';
SELECT countIf(explain LIKE '%Materializing CTE%') FROM (EXPLAIN
WITH t AS (SELECT number % 2 AS k, sum(number) AS s, s + 1 AS s1 FROM numbers(10) GROUP BY k)
SELECT a.k, a.s1 FROM t AS a INNER JOIN t AS b USING (k));

SELECT '-- a CTE read only under LIMIT 0 in the plan of a CTE that is read is not calculated';
WITH
    a AS (SELECT sum(intDiv(1, number)) AS s FROM numbers(1)),
    b AS (SELECT count() AS v FROM (SELECT s FROM a LIMIT 0))
SELECT v FROM b
UNION ALL
SELECT v FROM b
SETTINGS exact_rows_before_limit = 0;

SELECT '-- the same under an always-false filter';
WITH
    a AS (SELECT sum(intDiv(1, number)) AS s FROM numbers(1)),
    b AS (SELECT count() AS v FROM (SELECT s FROM a WHERE 0))
SELECT v FROM b
UNION ALL
SELECT v FROM b
SETTINGS exact_rows_before_limit = 0;

SELECT '-- that CTE is calculated when it is also read by a live branch';
SELECT * FROM
(
    WITH
        a AS (SELECT sum(number) AS s FROM numbers(3)),
        b AS (SELECT count() AS v FROM (SELECT s FROM a LIMIT 0))
    SELECT v FROM b
    UNION ALL
    SELECT v FROM b
    UNION ALL
    SELECT s FROM a
    UNION ALL
    SELECT s FROM a
)
ORDER BY 1
SETTINGS exact_rows_before_limit = 0;
