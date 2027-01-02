SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET max_rows_to_group_by = 0, rewrite_in_to_join = 0;
SET make_distributed_plan = 0, distributed_plan_execute_locally = 1;
SET use_index_for_in_with_subqueries = 1;

DROP TABLE IF EXISTS t_nested_set;
CREATE TABLE t_nested_set (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_nested_set SELECT number FROM numbers(100);

-- Local filtering still works when index analysis drops the explicit values.
SELECT count() FROM t_nested_set WHERE k IN (SELECT number FROM numbers(10))
SETTINGS use_index_for_in_with_subqueries_max_values = 9;

-- The outer plan ships all ten values both at the threshold and one above it.
SELECT c FROM
(
    SELECT count() AS c FROM t_nested_set WHERE k IN (SELECT number FROM numbers(10))
    SETTINGS make_distributed_plan = 0
)
SETTINGS make_distributed_plan = 1, use_index_for_in_with_subqueries_max_values = 10;

SELECT c FROM
(
    SELECT count() AS c FROM t_nested_set WHERE k IN (SELECT number FROM numbers(10))
    SETTINGS make_distributed_plan = 0
)
SETTINGS make_distributed_plan = 1, use_index_for_in_with_subqueries_max_values = 9;

-- A set used as a value is built after index analysis.
SELECT s FROM
(
    SELECT sum(k IN (SELECT number FROM numbers(10))) AS s FROM t_nested_set
    SETTINGS make_distributed_plan = 0
)
SETTINGS make_distributed_plan = 1, use_index_for_in_with_subqueries_max_values = 9;

DROP TABLE t_nested_set;
