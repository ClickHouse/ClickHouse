-- Merging two expression steps folds constants; the header of the merged step must match its DAG after that.

-- A function that is constant for a non-constant argument.
SELECT x FROM system.one ARRAY JOIN [isNull(arrayJoin([NULL])) + arrayJoin([1])] AS x
SETTINGS query_plan_merge_expressions = 1, query_plan_lift_up_array_join = 1;

SELECT x FROM system.one ARRAY JOIN [isNotNull(arrayJoin([NULL])) + arrayJoin([1])] AS x
SETTINGS query_plan_merge_expressions = 1, query_plan_lift_up_array_join = 1;

-- A lambda of a serialized plan.
SELECT *, arr_x FROM remote('127.0.0.1', system, one)
ARRAY JOIN arrayFilter(a -> ((a, arrayJoin([1])) IN (NULL)), [1]) AS arr_x
SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 1, query_plan_merge_expressions = 1, query_plan_lift_up_array_join = 1;

SELECT *, arr_x FROM remote('127.0.0.1', system, one)
ARRAY JOIN arrayFilter(a -> ((a, arrayJoin([1])) NOT IN (NULL)), [1]) AS arr_x
SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 1, query_plan_merge_expressions = 1, query_plan_lift_up_array_join = 1;

SELECT * FROM remote('127.0.0.1', system, one)
ARRAY JOIN arrayFilter(a -> ((a, arrayJoin([])) IN (NULL)), []) AS arr_x
SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 1, query_plan_merge_expressions = 1, query_plan_lift_up_array_join = 1;
