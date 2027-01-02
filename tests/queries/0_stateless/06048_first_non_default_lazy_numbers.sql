-- Every row needs a different prefix. Zero in the first argument is a value, and
-- the row with only defaults must remain `NULL` even after widening the arguments.
SELECT firstNonDefault(a, toUInt32(b), c, intDiv(toUInt32(12), d)) AS result
FROM values('a Nullable(UInt16), b Float64, c UInt8, d UInt32',
    (0, nan, 1, 0), (NULL, 2., 1, 0), (NULL, 0., 3, 0), (NULL, 0., 0, 3), (NULL, 0., 0, 15))
ORDER BY result
SETTINGS short_circuit_function_evaluation = 'enable';

-- Widening preserves the sign of negative zero, which is non-default.
SELECT reinterpretAsUInt64(firstNonDefault(a, toFloat64(b)))
FROM values('a Float32, b UInt32', (-0., 1), (0., 2))
ORDER BY b
SETTINGS short_circuit_function_evaluation = 'force_enable';

-- A literal `NULL` makes the result nullable without resolving any rows.
SELECT firstNonDefault(NULL, a, NULL, toUInt32(b)) AS result
FROM values('a UInt32, b String', (1, 'unused'), (0, '2'), (0, '0'))
ORDER BY result
SETTINGS short_circuit_function_evaluation = 'enable';
