-- The interpolation of an unused column of an automatically materialized CTE is discarded together with the column
-- when the CTE is inlined, so it must not count as a use of the column: the CTE must be inlined rather than calculated.

SET enable_analyzer = 1;
-- With parallel replicas, CTEs are not materialized automatically.
SET enable_parallel_replicas = 0;
SET enable_automatic_cte_materialization = 1;

SELECT 'unused column interpolated by itself';
WITH t AS
(
    SELECT number AS n, sum(intDiv(1, number)) AS unused
    FROM numbers(1)
    GROUP BY number
    ORDER BY n WITH FILL
    INTERPOLATE (unused AS unused + 1)
)
SELECT a.n FROM t AS a CROSS JOIN t AS b;

SELECT 'unused column interpolated by another unused column';
WITH t AS
(
    SELECT number AS n, sum(intDiv(1, number)) AS unused1, sum(intDiv(1, number)) AS unused2
    FROM numbers(1)
    GROUP BY number
    ORDER BY n WITH FILL
    INTERPOLATE (unused2 AS unused1 + 1)
)
SELECT a.n FROM t AS a CROSS JOIN t AS b;

-- The interpolation of a used column needs the expression of the unused column, so the CTE stays materialized.
SELECT 'used column interpolated by an unused column';
SELECT count() > 0 FROM
(
    EXPLAIN
    WITH t AS
    (
        SELECT number AS n, sum(number) AS v, sum(number + 1) AS unused
        FROM numbers(3)
        GROUP BY number
        ORDER BY n WITH FILL
        INTERPOLATE (v AS unused + 1)
    )
    SELECT a.n, a.v FROM t AS a CROSS JOIN t AS b
)
WHERE explain LIKE '%MaterializingCTE %';

WITH t AS
(
    SELECT number AS n, sum(number) AS v, sum(number + 1) AS unused
    FROM numbers(3)
    GROUP BY number
    ORDER BY n WITH FILL
    INTERPOLATE (v AS unused + 1)
)
SELECT a.n, a.v FROM t AS a CROSS JOIN t AS b ORDER BY ALL;
