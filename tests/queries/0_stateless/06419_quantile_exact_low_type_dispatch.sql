-- `quantileExactLow`, `quantilesExactLow` and the alias `medianExactLow` share one factory
-- that selects the implementation from the type of the argument
-- (src/AggregateFunctions/AggregateFunctionQuantileExactLow.cpp). This test calls them once
-- per argument type family: the ten basic numeric types, `Date` and `Decimal256`.
--
-- The expected values follow the documentation of the two functions, which is the
-- FunctionDocumentation block in that same file (published as
-- reference/functions/aggregate-functions/quantileExactLow and .../quantilesExactLow):
-- at level 0.5 the result is the lower of the two middle values when the number of elements
-- is even, and for every other level it is the element at index `level * size_of_array`.

-- The ten basic numeric types. The values are 0..9, so the lower median is 4 for all of them.
SELECT
    quantileExactLow(toUInt8(number)),
    quantileExactLow(toUInt16(number)),
    quantileExactLow(toUInt32(number)),
    quantileExactLow(toUInt64(number)),
    quantileExactLow(toInt8(number)),
    quantileExactLow(toInt16(number)),
    quantileExactLow(toInt32(number)),
    quantileExactLow(toInt64(number)),
    quantileExactLow(toFloat32(number)),
    quantileExactLow(toFloat64(number))
FROM numbers(10);

-- Several levels in one pass: 0.25 -> index 2, 0.5 -> lower median (index 4), 0.75 -> index 7.
-- This is the example of `quantilesExactLow` from the documentation.
SELECT quantilesExactLow(0.25, 0.5, 0.75)(toInt64(number)) FROM numbers(10);

-- `medianExactLow` is an alias of `quantileExactLow`, so it gives the same lower median.
SELECT medianExactLow(toInt32(number)) FROM numbers(10);

-- Date: the values are 2020-01-01 .. 2020-01-10, so the lower median is the fifth day,
-- and the levels 0.25 and 0.75 give the days at index 2 and index 7.
SELECT quantileExactLow(toDate('2020-01-01') + number) FROM numbers(10);
SELECT quantilesExactLow(0.25, 0.75)(toDate('2020-01-01') + number) FROM numbers(10);
SELECT toTypeName(quantileExactLow(toDate('2020-01-01') + number)) FROM numbers(10);

-- Decimal256: the values are 0.25, 0.50, ... 2.50, so the lower median is the one at index 4.
SELECT quantileExactLow(toDecimal256(number / 4, 2)) FROM numbers(1, 10);
-- 0.2 -> index 2 -> 0.75, 0.5 -> lower median (index 4) -> 1.25, 0.6 -> index 6 -> 1.75.
SELECT quantilesExactLow(0.2, 0.5, 0.6)(toDecimal256(number / 4, 2)) FROM numbers(1, 10);
-- The result keeps the precision and the scale of the argument.
SELECT toTypeName(quantileExactLow(toDecimal256(number / 4, 2))) FROM numbers(1, 10);
