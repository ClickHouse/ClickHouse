-- The left side of the `CROSS` join is one relation in the join graph, and the right side is flattened.
-- Both sides return only `__join_result_dummy`, and the join reordering took the right column for the left input.

SELECT count()
FROM numbers(2) AS a LEFT ANY JOIN numbers(3) AS b ON a.number = b.number,
     numbers(4) AS c, numbers(5) AS d
WHERE c.number = d.number
SETTINGS query_plan_optimize_join_order_limit = 0;

SELECT count()
FROM numbers(2) AS a LEFT ANY JOIN numbers(3) AS b ON a.number = b.number,
     numbers(4) AS c, numbers(5) AS d
WHERE c.number = d.number
SETTINGS query_plan_optimize_join_order_limit = 10;
