-- An unused column of an automatically materialized CTE that occurs only in a branch of a short-circuit function
-- of a used column or another clause is calculated only for some rows when the CTE is inlined, so it must not count
-- as a use of the column: the CTE must be inlined rather than calculated with the column for all rows.

SET enable_analyzer = 1;
-- With parallel replicas, CTEs are not materialized automatically.
SET enable_parallel_replicas = 0;
SET enable_automatic_cte_materialization = 1;
SET short_circuit_function_evaluation = 'enable';

SELECT 'unused column in a branch of if of a used column';
WITH t AS
(
    SELECT number,
           intDiv(1, sum(number)) AS unused,
           if(number = 0, toUInt64(7), unused) AS v
    FROM numbers(1)
    GROUP BY number
)
SELECT a.number, a.v FROM t AS a CROSS JOIN t AS b;

SELECT 'unused column in a branch of if in ORDER BY';
WITH t AS
(
    SELECT number,
           intDiv(1, sum(number)) AS unused
    FROM numbers(1)
    GROUP BY number
    ORDER BY if(number = 0, toUInt64(7), unused)
)
SELECT a.number FROM t AS a CROSS JOIN t AS b;

-- The condition of `if` is evaluated for all rows, so the CTE stays materialized.
SELECT 'unused column in the condition of if';
SELECT count() > 0 FROM
(
    EXPLAIN
    WITH t AS
    (
        SELECT number, sum(number + 1) AS unused, if(unused > 1, 1, 2) AS v
        FROM numbers(3)
        GROUP BY number
    )
    SELECT a.number, a.v FROM t AS a CROSS JOIN t AS b
)
WHERE explain LIKE '%MaterializingCTE %';

WITH t AS
(
    SELECT number, sum(number + 1) AS unused, if(unused > 1, 1, 2) AS v
    FROM numbers(3)
    GROUP BY number
)
SELECT a.number, a.v FROM t AS a CROSS JOIN t AS b ORDER BY ALL;
