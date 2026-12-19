-- Splitting the filter would turn `number` into a `ColumnConst` before `isConstant` sees it.
SELECT number
FROM numbers(10)
WHERE number = 0 AND isConstant(number) = 0
SETTINGS max_threads = 1, enable_parallel_replicas = 0, query_plan_filter_push_down = 0,
    short_circuit_function_evaluation = 'disable', optimize_constant_columns_after_filter = 1, query_plan_merge_filters = 1;
