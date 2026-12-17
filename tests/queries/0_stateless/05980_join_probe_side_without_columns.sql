-- Random settings limits: query_plan_remove_unused_columns=(1, None)

-- The probe side of a join reads no columns when its only column is under an `IN` folded to a constant,
-- and must keep its rows: https://github.com/ClickHouse/ClickHouse/issues/136071

-- The join runs in `JoiningTransform` (`JOIN FillRightFirst`) and its probe input has no columns: that is the path under test.
SELECT countIf(explain ILIKE '%#0 Empty header%') = 1 AND countIf(explain ILIKE '%Join (JOIN FillRightFirst)%') = 1 FROM (
    EXPLAIN input_headers = 1 SELECT t2.number FROM numbers(3) AS t1 INNER JOIN numbers(3) AS t2 ON t2.number <= (t1.number IN (NULL)) + 5
    SETTINGS query_plan_remove_unused_columns = 1, query_plan_optimize_join_order_randomize = 0, query_plan_join_swap_table = 'false'
);
SELECT t2.number FROM numbers(3) AS t1 INNER JOIN numbers(3) AS t2 ON t2.number <= (t1.number IN (NULL)) + 5 ORDER BY ALL
SETTINGS query_plan_remove_unused_columns = 1, query_plan_optimize_join_order_randomize = 0, query_plan_join_swap_table = 'false';
SELECT t2.number FROM numbers(3) AS t1 INNER JOIN numbers(3) AS t2 ON t2.number <= (t1.number IN ()) + 5 ORDER BY ALL;
SELECT t1.number FROM numbers(3) AS t1 INNER JOIN numbers(3) AS t2 ON t1.number <= (t2.number IN (NULL)) + 5 ORDER BY ALL;
SELECT t1.number FROM numbers(3) AS t1 INNER JOIN numbers(3) AS t2 ON t1.number <= (t2.number IN (NULL)) + 5 ORDER BY ALL
SETTINGS query_plan_join_swap_table = 'true', query_plan_optimize_join_order_limit = 10;
