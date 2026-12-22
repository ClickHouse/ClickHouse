-- The pruning of unused columns folds an operand of the join condition to a constant.
-- The join must still know the side of that operand.

SET enable_analyzer = 1;

-- A folded operand of the equality.
SELECT a.l, b.r
FROM (SELECT number AS l FROM numbers(3)) AS a
ASOF LEFT JOIN (SELECT number AS r FROM numbers(4)) AS b
    ON isNotNull(a.l) = b.r % 2 AND a.l >= b.r
ORDER BY a.l
SETTINGS query_plan_remove_unused_columns = 0;

SELECT a.l, b.r
FROM (SELECT number AS l FROM numbers(3)) AS a
ASOF LEFT JOIN (SELECT number AS r FROM numbers(4)) AS b
    ON isNotNull(a.l) = b.r % 2 AND a.l >= b.r
ORDER BY a.l
SETTINGS query_plan_remove_unused_columns = 1;

-- A folded operand of the inequality, from the left side and from the right side.
SELECT a.l, b.r
FROM (SELECT number AS l FROM numbers(8)) AS a
ASOF LEFT JOIN (SELECT number AS r FROM numbers(5)) AS b
    ON a.l % 2 = b.r % 2 AND length(toTypeName(a.l)) >= b.r
ORDER BY a.l
SETTINGS query_plan_remove_unused_columns = 1;

SELECT a.l, b.r % 2
FROM (SELECT number AS l FROM numbers(8)) AS a
ASOF LEFT JOIN (SELECT number + 1 AS r FROM numbers(5)) AS b
    ON a.l % 2 = b.r % 2 AND a.l >= length(toTypeName(b.r))
ORDER BY a.l
SETTINGS query_plan_remove_unused_columns = 1;

-- A distributed plan serializes the join. The serialized step must have the side of the folded operand.
SELECT a.l, b.r
FROM (SELECT number AS l FROM numbers(8)) AS a
ASOF LEFT JOIN (SELECT number AS r FROM numbers(5)) AS b
    ON a.l % 2 = b.r % 2 AND length(toTypeName(a.l)) >= b.r
ORDER BY a.l
SETTINGS query_plan_remove_unused_columns = 1, query_plan_use_new_logical_join_step = 1, enable_parallel_replicas = 0,
    make_distributed_plan = 1, distributed_plan_execute_locally = 1, distributed_plan_workers_num = 2,
    distributed_plan_fallback_to_local_execution = 0;
