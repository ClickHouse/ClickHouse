-- The header of an expression step must match its DAG after a function with a known constant result is folded.

-- Folded when the pipeline is built.
SELECT x FROM system.one ARRAY JOIN [isNull(arrayJoin([NULL])) + arrayJoin([1])] AS x
SETTINGS compile_expressions = 1, query_plan_merge_expressions = 0, query_plan_remove_unused_columns = 0, query_plan_lift_up_array_join = 1;

SELECT x FROM system.one ARRAY JOIN [isNotNull(arrayJoin([NULL])) + arrayJoin([1])] AS x
SETTINGS compile_expressions = 1, query_plan_merge_expressions = 0, query_plan_remove_unused_columns = 0, query_plan_lift_up_array_join = 1;

-- Folded when unused columns are removed; `y` still needs the argument.
SELECT dummy, x, y FROM system.one ARRAY JOIN [isNull(arrayJoin([NULL])) + arrayJoin([1])] AS x, [arrayJoin([NULL])] AS y
SETTINGS compile_expressions = 0, query_plan_merge_expressions = 0, query_plan_remove_unused_columns = 1, query_plan_lift_up_array_join = 1;
