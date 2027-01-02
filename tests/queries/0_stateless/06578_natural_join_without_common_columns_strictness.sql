-- If there are no matching columns for a `NATURAL JOIN`, it functions like a `CROSS JOIN`, which has no strictness.

SELECT count() FROM (SELECT number AS a FROM numbers(2)) AS l NATURAL JOIN (SELECT number AS b FROM numbers(3)) AS r
SETTINGS join_default_strictness = 'ANY';

SELECT count() FROM (SELECT number AS a FROM numbers(2)) AS l NATURAL JOIN (SELECT number AS b FROM numbers(3)) AS r
SETTINGS join_default_strictness = 'ANY', any_join_distinct_right_table_keys = 1;

SELECT count() FROM (SELECT number AS a FROM numbers(2)) AS l NATURAL JOIN (SELECT number AS b FROM numbers(3)) AS r
SETTINGS join_default_strictness = 'ANY', any_join_distinct_right_table_keys = 1, query_plan_optimize_join_order_algorithm = 'greedy';

-- The join is sent in a query plan, and a `CROSS` join with a `SEMI` strictness is refused there.
SELECT count() FROM (SELECT number AS a FROM numbers(2)) AS l NATURAL JOIN (SELECT number AS b FROM numbers(3)) AS r
SETTINGS join_default_strictness = 'ANY', any_join_distinct_right_table_keys = 1, query_plan_optimize_join_order_limit = 0,
    make_distributed_plan = 1, enable_parallel_replicas = 0, distributed_plan_execute_locally = 1, distributed_plan_fallback_to_local_execution = 0,
    max_rows_to_group_by = 0;

SELECT count() FROM (SELECT number AS a FROM numbers(2)) AS l NATURAL FULL JOIN (SELECT number AS b FROM numbers(3)) AS r
SETTINGS join_default_strictness = 'ANY', any_join_distinct_right_table_keys = 0;

-- With a common column it is a `FULL` join, which does not support `ANY`.
SELECT count() FROM (SELECT number AS a FROM numbers(2)) AS l NATURAL FULL JOIN (SELECT number AS a FROM numbers(3)) AS r
SETTINGS join_default_strictness = 'ANY', any_join_distinct_right_table_keys = 0; -- { serverError NOT_IMPLEMENTED }
