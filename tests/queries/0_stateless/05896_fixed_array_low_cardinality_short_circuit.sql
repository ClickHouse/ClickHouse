-- A branch of a conditional function computed lazily with the short-circuit evaluation has the same type as when it is computed
-- normally: `FixedArray` is converted to `Array` before `LowCardinality` is removed from the result.

SELECT CASE number
    WHEN 0 THEN CAST([toString(number)], 'FixedArray(1, LowCardinality(String))')
    ELSE CAST([toString(number + 1)], 'FixedArray(1, LowCardinality(String))')
END AS x, toTypeName(x)
FROM numbers(3)
SETTINGS short_circuit_function_evaluation = 'enable';

SELECT CASE number
    WHEN 0 THEN CAST([toString(number)], 'FixedArray(1, LowCardinality(String))')
    ELSE CAST([toString(number + 1)], 'FixedArray(1, LowCardinality(String))')
END AS x, toTypeName(x)
FROM numbers(3)
SETTINGS short_circuit_function_evaluation = 'disable';

SELECT if(number % 2 = 0, CAST([[toString(number)]], 'FixedArray(1, 1, LowCardinality(String))'), CAST([['-']], 'FixedArray(1, 1, LowCardinality(String))')) AS x, toTypeName(x)
FROM numbers(3)
SETTINGS short_circuit_function_evaluation = 'force_enable';

SELECT multiIf(number = 0, CAST([toString(number), 'a'], 'FixedArray(2, LowCardinality(Nullable(String)))'), number = 1, CAST([NULL, 'b'], 'FixedArray(2, LowCardinality(Nullable(String)))'), CAST(['c', toString(number)], 'FixedArray(2, LowCardinality(Nullable(String)))')) AS x, toTypeName(x)
FROM numbers(3)
SETTINGS short_circuit_function_evaluation = 'enable';
