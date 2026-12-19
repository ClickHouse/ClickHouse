-- Numeric type dispatch of the quantileExactExclusive factory.
--
-- src/AggregateFunctions/AggregateFunctionQuantileExactExclusive.cpp:36-38:
-- createAggregateFunctionQuantile selects the implementation with
-- FOR_BASIC_NUMERIC_TYPES(DISPATCH) (src/DataTypes/IDataType.h), one
-- `if (which.idx == TypeIndex::TYPE)` per basic numeric type. The stateless
-- suite only passes UInt8, UInt32, UInt64 and Int64 arguments, so the UInt16,
-- Int8, Int16, Int32, Float32 and Float64 arms are never taken and a wrong or
-- missing specialization for them would go unnoticed.
--
-- Expected values come from the exclusive (R-6 / Excel PERCENTILE.EXC) method
-- documented in the FunctionDocumentation::Description of the same file and
-- implemented in src/AggregateFunctions/QuantileExact.h: for the sorted sample
-- x = 1..9 (n = 9) the rank is h = level * (n + 1) and the result is
-- x[floor(h)] + (h - floor(h)) * (x[floor(h) + 1] - x[floor(h)]), 1-based:
--   level 0.25 -> h = 2.5 -> x[2] + 0.5 * (x[3] - x[2]) = 2 + 0.5 * 1 = 2.5
--   level 0.5  -> h = 5   -> x[5]                                    = 5
-- The inclusive method returns 3 for level 0.25, so 2.5 is specific to the
-- exclusive one. Both ranks are interior (0.1 < level < 0.9), so no clamping
-- to the minimum or the maximum is involved, and 1..9, 2.5 and 5 are exact in
-- every type below, so all ten arms must return the same two values.

SELECT quantileExactExclusive(0.25)(toUInt8(number + 1)) FROM numbers(9);
SELECT quantileExactExclusive(0.5)(toUInt8(number + 1)) FROM numbers(9);

SELECT quantileExactExclusive(0.25)(toUInt16(number + 1)) FROM numbers(9);
SELECT quantileExactExclusive(0.5)(toUInt16(number + 1)) FROM numbers(9);

SELECT quantileExactExclusive(0.25)(toUInt32(number + 1)) FROM numbers(9);
SELECT quantileExactExclusive(0.5)(toUInt32(number + 1)) FROM numbers(9);

SELECT quantileExactExclusive(0.25)(toUInt64(number + 1)) FROM numbers(9);
SELECT quantileExactExclusive(0.5)(toUInt64(number + 1)) FROM numbers(9);

SELECT quantileExactExclusive(0.25)(toInt8(number + 1)) FROM numbers(9);
SELECT quantileExactExclusive(0.5)(toInt8(number + 1)) FROM numbers(9);

SELECT quantileExactExclusive(0.25)(toInt16(number + 1)) FROM numbers(9);
SELECT quantileExactExclusive(0.5)(toInt16(number + 1)) FROM numbers(9);

SELECT quantileExactExclusive(0.25)(toInt32(number + 1)) FROM numbers(9);
SELECT quantileExactExclusive(0.5)(toInt32(number + 1)) FROM numbers(9);

SELECT quantileExactExclusive(0.25)(toInt64(number + 1)) FROM numbers(9);
SELECT quantileExactExclusive(0.5)(toInt64(number + 1)) FROM numbers(9);

SELECT quantileExactExclusive(0.25)(toFloat32(number + 1)) FROM numbers(9);
SELECT quantileExactExclusive(0.5)(toFloat32(number + 1)) FROM numbers(9);

SELECT quantileExactExclusive(0.25)(toFloat64(number + 1)) FROM numbers(9);
SELECT quantileExactExclusive(0.5)(toFloat64(number + 1)) FROM numbers(9);
