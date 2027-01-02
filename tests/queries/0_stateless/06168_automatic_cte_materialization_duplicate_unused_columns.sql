-- Two unused columns of an automatically materialized CTE with the same expression must not make each other count
-- as calculated anyway: the CTE is inlined and neither of them is calculated.

SET enable_analyzer = 1;
-- With parallel replicas, CTEs are not materialized automatically.
SET enable_parallel_replicas = 0;
SET enable_automatic_cte_materialization = 1;

WITH t AS
(
    SELECT number,
           sum(intDiv(1, number)) AS unused1,
           sum(intDiv(1, number)) AS unused2
    FROM numbers(1)
    GROUP BY number
)
SELECT a.number FROM t AS a CROSS JOIN t AS b;

-- An unused column whose expression is contained in another unused column.
WITH t AS
(
    SELECT number,
           sum(intDiv(1, number)) AS unused1,
           sum(intDiv(1, number)) + 1 AS unused2
    FROM numbers(1)
    GROUP BY number
)
SELECT a.number FROM t AS a CROSS JOIN t AS b;

-- A used column still keeps the same expression calculated, so the CTE stays materialized.
WITH t AS
(
    SELECT number,
           sum(number + 1) AS s,
           sum(number + 1) AS unused
    FROM numbers(3)
    GROUP BY number
)
SELECT a.number, a.s FROM t AS a INNER JOIN t AS b USING (number) ORDER BY a.number;
