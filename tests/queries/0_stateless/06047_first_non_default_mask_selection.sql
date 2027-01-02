-- The second argument's zero is also the default after widening to `UInt64`.
SELECT firstNonDefault(a, toUInt32(b)) AS result
FROM values('a UInt64, b Float64', (1, nan), (0, 0.), (0, 42.), (2, inf))
ORDER BY result
SETTINGS short_circuit_function_evaluation = 'enable';

-- With a `Nullable` result, two default arguments must yield `NULL`.
SELECT firstNonDefault(a, toUInt32(b)) AS result
FROM values('a Nullable(UInt32), b Float64', (1, nan), (NULL, 0.), (NULL, 42.), (0, inf))
ORDER BY result
SETTINGS short_circuit_function_evaluation = 'enable';
