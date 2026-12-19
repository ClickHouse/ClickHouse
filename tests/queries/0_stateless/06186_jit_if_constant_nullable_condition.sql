SET compile_expressions = 1, min_count_to_compile_expression = 0;

-- The selected branch of a constant Nullable condition is a constant: it must stay one when the expression is compiled.
SELECT if(CAST(1, 'Nullable(UInt8)'), 0, number / 2) AS r FROM numbers(3) WHERE r >= 0;
SELECT if(CAST(0, 'Nullable(UInt8)'), number / 2, 0) AS r FROM numbers(3) WHERE r >= 0;
SELECT if(CAST(NULL, 'Nullable(UInt8)'), number / 2, 0) AS r FROM numbers(3) WHERE r >= 0;
-- The selected branch is not a constant: computed per row.
SELECT if(CAST(1, 'Nullable(UInt8)'), number / 2, 0) AS r FROM numbers(3) WHERE r >= 0 ORDER BY r;
-- Scalar subqueries fold to Nullable constants.
SELECT if(number = 0 OR (SELECT CAST(0, 'Nullable(UInt64)')) = 0, 0, number / (SELECT CAST(2, 'Nullable(UInt64)'))) AS r FROM numbers(3) WHERE r >= 0;
-- multiIf with a branch selected by constant conditions.
SELECT multiIf(0, number / 3, 1, 5, number / 2) AS r FROM numbers(3) WHERE r >= 0;
SELECT multiIf(CAST(1, 'Nullable(UInt8)'), 0, number = 1, 1, number / 2) AS r FROM numbers(3) WHERE r >= 0;
-- A folded multiIf keeps the aggregate state version of its result type.
WITH (SELECT CAST(uniqState(number) AS AggregateFunction(0, uniq, UInt64)) FROM numbers(3)) AS old
SELECT toTypeName(y), finalizeAggregation(y)
FROM (SELECT arrayJoin(groupArray(x)) AS y FROM (SELECT multiIf(0, current, 1, old, current) AS x FROM (SELECT CAST(uniqState(number) AS AggregateFunction(1, uniq, UInt64)) AS current FROM numbers(2) GROUP BY number)));
-- The unselected branches of a folded expression are not evaluated, even with short-circuit evaluation disabled.
-- The selected branch 0 (UInt8) is not of the result type (UInt64), so the analyzer does not replace the function by it before planning.
SELECT if(CAST(1, 'Nullable(UInt8)'), 0, intDiv(toUInt64(1), number)) AS r FROM numbers(3) WHERE r >= 0 SETTINGS short_circuit_function_evaluation = 'disable';
SELECT multiIf(0, intDiv(toUInt64(1), number), 1, 0, intDiv(toUInt64(1), number)) AS r FROM numbers(3) WHERE r >= 0 SETTINGS short_circuit_function_evaluation = 'disable';
