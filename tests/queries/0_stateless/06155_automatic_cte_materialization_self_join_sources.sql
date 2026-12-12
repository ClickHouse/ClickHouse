-- An expression over one side of a self join must not be mistaken for the same expression over the other side
-- when checking whether an unused column of an automatically materialized CTE is calculated anyway.

SET enable_analyzer = 1;
-- With parallel replicas, CTEs are not materialized automatically.
SET enable_parallel_replicas = 0;
SET enable_automatic_cte_materialization = 1;

-- `ORDER BY` uses `a.number`, the unused aggregate uses `b.number`: the CTE is inlined and the aggregate is not calculated.
WITH t AS
(
    SELECT a.number AS n, sum(intDiv(1, b.number)) AS unused
    FROM numbers(2) AS a CROSS JOIN numbers(2) AS b
    WHERE a.number = 1 AND b.number = 0
    GROUP BY a.number
    ORDER BY sum(intDiv(1, a.number))
)
SELECT x.n FROM t AS x CROSS JOIN t AS y;

-- The same with a key of the aggregation over `a.number` and an unused column over `b.number`.
WITH t AS
(
    SELECT a.number AS n, intDiv(1, b.number) AS unused
    FROM numbers(2) AS a CROSS JOIN numbers(2) AS b
    WHERE a.number = 1 AND b.number = 0
    GROUP BY intDiv(1, a.number), a.number, b.number
)
SELECT x.n FROM t AS x CROSS JOIN t AS y;
