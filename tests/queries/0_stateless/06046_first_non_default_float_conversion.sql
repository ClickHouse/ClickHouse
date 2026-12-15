-- Float-to-integer casts can throw even when the input is `Nullable`.
SELECT firstNonDefault(a, toUInt32(b)) AS result
FROM values('a UInt32, b Nullable(Float64)', (1, nan), (0, 42.), (2, inf), (0, NULL))
ORDER BY result
SETTINGS short_circuit_function_evaluation = 'enable';

SELECT firstNonDefault(a, toUInt32(b))
FROM values('a UInt32, b Float64', (0, nan))
SETTINGS short_circuit_function_evaluation = 'enable'; -- { serverError CANNOT_CONVERT_TYPE }
