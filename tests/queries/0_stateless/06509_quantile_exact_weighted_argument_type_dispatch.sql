-- quantileExactWeighted dispatches on the type of its first argument in
-- createAggregateFunctionQuantile (src/AggregateFunctions/AggregateFunctionQuantileExactWeighted.cpp).
-- The FunctionDocumentation in that file lists (U)Int*, Int128, UInt128, Int256, UInt256, Float*,
-- Decimal*, Date, DateTime and DateTime64 as the accepted `expr` types, says that each value is
-- counted "as if it is present `weight` times", and that "for numeric data types the output format
-- matches the input format".
--
-- The values 0, 1, 2 with the weights 1, 1, 5 stand for the multiset {0, 1, 2, 2, 2, 2, 2},
-- so the weighted median is 2 and not the unweighted median 1.

SELECT
    quantileExactWeighted(0.5)(toUInt16(number), w),
    quantileExactWeighted(0.5)(toUInt32(number), w),
    quantileExactWeighted(0.5)(toInt8(number), w),
    quantileExactWeighted(0.5)(toInt64(number), w),
    quantileExactWeighted(0.5)(toInt128(number), w),
    quantileExactWeighted(0.5)(toUInt128(number), w)
FROM (SELECT number, if(number = 2, 5, 1) AS w FROM numbers(3));

-- The 128-bit widths come back unchanged, they are not widened to UInt64 and not turned into Float64.
SELECT
    toTypeName(quantileExactWeighted(0.5)(toInt128(number), w)),
    toTypeName(quantileExactWeighted(0.5)(toUInt128(number), w))
FROM (SELECT number, if(number = 2, 5, 1) AS w FROM numbers(3));

-- Decimal512 keeps the scale: the weighted median of {0.5, 1.5, 2.5, 2.5, 2.5, 2.5, 2.5} is 2.5.
SELECT quantileExactWeighted(0.5)(toDecimal512(number, 1) + toDecimal512('0.5', 1), w)
FROM (SELECT number, if(number = 2, 5, 1) AS w FROM numbers(3));

-- String is not one of the accepted types.
SELECT quantileExactWeighted(0.5)('a', 1); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
