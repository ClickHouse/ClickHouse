-- quantileBFloat16 and quantilesBFloat16 pick their implementation from the type of
-- the argument. Only UInt8, UInt16, UInt64, Float64, Date and DateTime arguments were
-- covered by a test; UInt32, Int8, Int16, Int32, Int64 and Float32 were not.
-- Expected behaviour: the FunctionDocumentation block in
-- src/AggregateFunctions/AggregateFunctionQuantileBFloat16.cpp. The argument is
-- converted to bfloat16 (7 fraction bits) and the quantile of that histogram is
-- returned as Float64. Its documented example,
-- quantilesBFloat16(0.25, 0.5, 0.75)(number) FROM numbers(10) = [2, 4, 7], fixes the
-- level convention: the smallest value whose rank reaches ceil(count * level).
-- Every input below is exactly representable in bfloat16, so the approximate result
-- equals the exact order statistic.

-- 1 .. 9: ranks ceil(9 * 0.25) = 3, ceil(9 * 0.5) = 5 and ceil(9 * 0.75) = 7.
SELECT toTypeName(x), toTypeName(quantileBFloat16(0.5)(x)), quantileBFloat16(0.5)(x), quantilesBFloat16(0.25, 0.75)(x)
FROM (SELECT toUInt32(number + 1) AS x FROM numbers(9));

-- -4 .. 4: the same ranks 3, 5 and 7 of 9, so -2, 0 and 2.
SELECT toTypeName(x), toTypeName(quantileBFloat16(0.5)(x)), quantileBFloat16(0.5)(x), quantilesBFloat16(0.25, 0.75)(x)
FROM (SELECT toInt8(toInt64(number) - 4) AS x FROM numbers(9));

SELECT toTypeName(x), toTypeName(quantileBFloat16(0.5)(x)), quantileBFloat16(0.5)(x), quantilesBFloat16(0.25, 0.75)(x)
FROM (SELECT toInt16(toInt64(number) - 4) AS x FROM numbers(9));

SELECT toTypeName(x), toTypeName(quantileBFloat16(0.5)(x)), quantileBFloat16(0.5)(x), quantilesBFloat16(0.25, 0.75)(x)
FROM (SELECT toInt32(toInt64(number) - 4) AS x FROM numbers(9));

SELECT toTypeName(x), toTypeName(quantileBFloat16(0.5)(x)), quantileBFloat16(0.5)(x), quantilesBFloat16(0.25, 0.75)(x)
FROM (SELECT toInt64(number) - 4 AS x FROM numbers(9));

-- 0, 0.25, .., 2: quarters keep the 7 fraction bits exact, so ranks 3, 5 and 7 give
-- 0.5, 1 and 1.5.
SELECT toTypeName(x), toTypeName(quantileBFloat16(0.5)(x)), quantileBFloat16(0.5)(x), quantilesBFloat16(0.25, 0.75)(x)
FROM (SELECT toFloat32(number / 4) AS x FROM numbers(9));
