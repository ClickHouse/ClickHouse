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
