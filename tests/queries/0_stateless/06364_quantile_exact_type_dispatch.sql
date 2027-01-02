-- Argument-type dispatch of quantileExact / quantilesExact, i.e. createAggregateFunctionQuantile
-- in src/AggregateFunctions/AggregateFunctionQuantileExact.cpp.
-- Expected behaviour: the FunctionDocumentation block of that file. The functions accept
-- (U)Int*, Int128/UInt128/Int256/UInt256, Float*, Decimal*, Date, DateTime and DateTime64,
-- they return the quantile "in the same output format as the input format", and they
-- require at least one argument.

-- Int8. The result keeps the signed 8-bit type, so the negative values sort below zero:
-- the ten values are -5..4 and the median is the element at index 0.5 * 10 = 5, that is 0.
SELECT quantileExact(toInt8(toInt64(number) - 5)) AS q, toTypeName(q) FROM numbers(10);

-- Int16. Same data as the documented example `SELECT quantileExact(number) FROM numbers(10)`,
-- which the documentation shows as 5.
SELECT quantileExact(toInt16(number)) AS q, toTypeName(q) FROM numbers(10);

-- quantilesExact over Int16. The documented example
-- `SELECT quantilesExact(0.25, 0.5, 0.75)(number) FROM numbers(10)` is shown as [2,5,7].
SELECT quantilesExact(0.25, 0.5, 0.75)(toInt16(number)) AS q, toTypeName(q) FROM numbers(10);

-- DateTime64. The explicit time zone keeps the printed result independent of `session_timezone`.
-- The five timestamps are 00:00:00..00:00:04 and the median is the one at index 0.5 * 5 = 2.
SELECT quantileExact(toDateTime64('2020-01-01 00:00:0' || toString(number), 3, 'UTC')) AS q, toTypeName(q) FROM numbers(5);

-- UInt128 and Int256. The seven values are 0..6 and the median is the one at index 0.5 * 7 = 3.
SELECT quantileExact(toUInt128(number)) AS q, toTypeName(q) FROM numbers(7);
SELECT quantileExact(toInt256(number)) AS q, toTypeName(q) FROM numbers(7);

-- "requires at least one argument" for both of the registered names.
SELECT quantileExact(); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT quantilesExact(); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
