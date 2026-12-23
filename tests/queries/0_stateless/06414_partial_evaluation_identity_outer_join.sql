-- identity has a valid value for one row, so the left join becomes inner
SELECT countIf(explain LIKE '%Type: INNER')
FROM
(
    EXPLAIN actions = 1, keep_logical_steps = 1
    SELECT *
    FROM numbers(3) AS a
    LEFT JOIN numbers(3) AS b ON a.number = b.number
    WHERE identity(b.number) = 1
    SETTINGS
        join_use_nulls = 0,
        query_plan_convert_outer_join_to_inner_join = 1,
        query_plan_convert_outer_join_to_inner_join_transitively = 0
);
