-- A value of a type containing `Nothing` has a binary form: a constant holding one ships with a distributed plan, and RowBinary writes and reads it.
-- https://github.com/ClickHouse/ClickHouse/issues/141489

-- The repros of the issue, in-process tasks and tasks on the workers. Strict mode makes a plan that falls back to
-- local execution throw, so the queries must be distributed; the test profile's `max_rows_to_group_by` would make the
-- aggregation fall back.
SELECT 1 GROUP BY emptyArrayToSingle(arrayFilter(x -> 1, []))
SETTINGS make_distributed_plan = 1, distributed_plan_fallback_to_local_execution = 0, max_rows_to_group_by = 0, distributed_plan_execute_locally = 1;
SELECT 1 GROUP BY emptyArrayToSingle(arrayFilter(x -> 1, []))
SETTINGS make_distributed_plan = 1, distributed_plan_fallback_to_local_execution = 0, max_rows_to_group_by = 0, distributed_plan_execute_locally = 0;
SELECT if(arraySort(x -> x, [])[toNullable(1)], throwIf(1), 2)
SETTINGS short_circuit_function_evaluation = 'enable', make_distributed_plan = 1, distributed_plan_fallback_to_local_execution = 0, distributed_plan_execute_locally = 1;
SELECT if(arraySort(x -> x, [])[toNullable(1)], throwIf(1), 2)
SETTINGS short_circuit_function_evaluation = 'enable', make_distributed_plan = 1, distributed_plan_fallback_to_local_execution = 0, distributed_plan_execute_locally = 0;

-- The `Tuple` and `Map` wrappers.
SELECT tuple([][1]), map('a', [][1]) FORMAT Null
SETTINGS make_distributed_plan = 1, distributed_plan_fallback_to_local_execution = 0, distributed_plan_execute_locally = 1;

-- RowBinary: the element of `Array(Nothing)` takes no bytes.
SELECT hex(formatRow('RowBinary', emptyArrayToSingle([])));
SELECT length(x) FROM format(RowBinary, 'x Array(Nothing)', unhex('0102'));
