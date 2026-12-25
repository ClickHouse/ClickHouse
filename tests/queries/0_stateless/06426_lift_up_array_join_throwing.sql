-- The empty array removes the zero divisor. The independent addition is safe to lift.
SELECT y, intDiv(6, x) AS z, x + 1
FROM values('arr Array(Int64), x Int64', ([], 0), ([2, 1], 2))
ARRAY JOIN arr AS y ORDER BY y
SETTINGS query_plan_lift_up_array_join = 0;

SELECT y, intDiv(6, x) AS z, x + 1
FROM values('arr Array(Int64), x Int64', ([], 0), ([2, 1], 2))
ARRAY JOIN arr AS y ORDER BY y
SETTINGS query_plan_lift_up_array_join = 1;

-- The joined element guards the division even on a surviving row.
SELECT y, if(y = 0, 0, intDiv(6, x))
FROM values('arr Array(Int64), x Int64', ([0], 0), ([1], 2))
ARRAY JOIN arr AS y ORDER BY y
SETTINGS query_plan_lift_up_array_join = 1, short_circuit_function_evaluation = 'force_enable';

-- Even a row-preserving join can guard a throwing branch with an element.
SELECT y, if(y = 0, 0, intDiv(6, x))
FROM values('arr Array(Int64), x Int64', ([0], 0), ([1], 2))
LEFT ARRAY JOIN arr AS y ORDER BY y
SETTINGS query_plan_lift_up_array_join = 1, short_circuit_function_evaluation = 'force_enable';

-- LEFT ARRAY JOIN preserves the zero divisor, so the error must still surface.
SELECT y, intDiv(6, x) FROM values('arr Array(Int64), x Int64', ([], 0))
LEFT ARRAY JOIN arr AS y SETTINGS query_plan_lift_up_array_join = 0; -- { serverError ILLEGAL_DIVISION }

SELECT y, intDiv(6, x) FROM values('arr Array(Int64), x Int64', ([], 0))
LEFT ARRAY JOIN arr AS y SETTINGS query_plan_lift_up_array_join = 1; -- { serverError ILLEGAL_DIVISION }

-- The default element filters out the zero divisor before the second conjunct runs.
SELECT y
FROM values('arr Array(Int64), x Int64', ([], 0), ([1], 2))
LEFT ARRAY JOIN arr AS y
WHERE y != 0 AND intDiv(6, x) > 0
SETTINGS query_plan_lift_up_array_join = 0, query_plan_filter_push_down = 0, short_circuit_function_evaluation = 'force_enable';
SELECT y
FROM values('arr Array(Int64), x Int64', ([], 0), ([1], 2))
LEFT ARRAY JOIN arr AS y
WHERE y != 0 AND intDiv(6, x) > 0
SETTINGS query_plan_lift_up_array_join = 0, query_plan_filter_push_down = 1, short_circuit_function_evaluation = 'force_enable';

-- Eager capture of items would copy 8000 * 8000 values of type `UInt64` before filtering.
DROP TABLE IF EXISTS aj_short_circuit_06426;
CREATE TABLE aj_short_circuit_06426 (items Array(UInt64)) ENGINE = Memory;
INSERT INTO aj_short_circuit_06426 SELECT range(8000);

SET enable_lazy_columns_replication = 1, short_circuit_function_evaluation = 'force_enable';
SELECT sum(if(item = 1, arrayMax(items), 0))
FROM aj_short_circuit_06426 ARRAY JOIN items AS item
SETTINGS query_plan_lift_up_array_join = 1, max_memory_usage = '100Mi';

SELECT count()
FROM aj_short_circuit_06426 ARRAY JOIN items AS item
WHERE NOT (arrayMax(items) > 0 AND item = 1)
SETTINGS query_plan_fuse_filter_into_array_join = 0, query_plan_filter_push_down = 0, max_memory_usage = '100Mi';

SELECT count()
FROM aj_short_circuit_06426 ARRAY JOIN items AS item
WHERE NOT (arrayMax(items) > 0 AND item = 1)
SETTINGS serialize_query_plan = 1, query_plan_filter_push_down = 0, max_memory_usage = '100Mi';

DROP TABLE aj_short_circuit_06426;

-- Move an independent projection as a unit, including its short-circuit mask.
SELECT sum(if(number = 0, 0, intDiv(1, number))) FROM numbers(2) ARRAY JOIN [1, 2] AS y
SETTINGS query_plan_lift_up_array_join = 1, short_circuit_function_evaluation = 'force_enable';

-- A constant element can itself guard the division. An empty array discards every row.
SELECT sum(if(y = 0, 0, intDiv(1, number))) FROM numbers(2) ARRAY JOIN [0] AS y
SETTINGS query_plan_lift_up_array_join = 1, short_circuit_function_evaluation = 'force_enable';
SELECT sum(intDiv(1, number)) FROM numbers(2) ARRAY JOIN CAST([], 'Array(UInt8)') AS y
SETTINGS query_plan_lift_up_array_join = 1;

-- The independent lambda should capture the large string before expansion.
SELECT sum(length(arrayMap(x -> substring(s, x, 1), range(10))))
FROM (SELECT materialize(randomString(10000)) AS s, range(100) AS r FROM numbers(20))
ARRAY JOIN r
SETTINGS query_plan_lift_up_array_join = 1, enable_lazy_columns_replication = 0, max_memory_usage = '100Mi';
