-- A reference to an automatically materialized CTE in a subquery that disables `enable_automatic_cte_materialization`
-- is inlined, so `intDiv(1, s)` is not evaluated for the rows that the filter skips.

SET enable_parallel_replicas = 0;
SET enable_automatic_cte_materialization = 1;
SET optimize_aggregation_in_order = 0;

WITH t AS
(
    SELECT sum(number) AS s, intDiv(1, s) AS v
    FROM numbers(2) GROUP BY number
)
SELECT * FROM
(
    SELECT a.v FROM t AS a CROSS JOIN t AS b WHERE a.s > 0
    SETTINGS enable_automatic_cte_materialization = 0
);
