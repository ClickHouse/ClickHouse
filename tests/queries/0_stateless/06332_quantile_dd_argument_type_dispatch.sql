-- Argument-type dispatch of the quantileDD / quantilesDD factory helper
-- (createAggregateFunctionQuantile, src/AggregateFunctions/AggregateFunctionQuantileDD.cpp).
-- Expected results follow the FunctionDocumentation block in that file: the argument is
-- "(U)Int*", "Float*", "Date" or "DateTime"; the result is Float64 for the numeric types and
-- "for Date and DateTime inputs the output format matches the input format"; the call needs
-- at least one argument, and any other argument type is rejected.
-- The sketch answer is approximate by construction: with relative_accuracy 0.01 the median of
-- {0..99} (each value twice) is reported as 48.91 instead of 49.5, and the Date / DateTime
-- answers are that same approximation truncated to the day / to the second.

SELECT 'every basic numeric argument type returns Float64, and the same multiset gives the same answer';
SELECT 'UInt8', toTypeName(quantileDD(0.01, 0.5)(toUInt8(number % 100))), round(quantileDD(0.01, 0.5)(toUInt8(number % 100)), 2) FROM numbers(200);
SELECT 'UInt16', toTypeName(quantileDD(0.01, 0.5)(toUInt16(number % 100))), round(quantileDD(0.01, 0.5)(toUInt16(number % 100)), 2) FROM numbers(200);
SELECT 'UInt32', toTypeName(quantileDD(0.01, 0.5)(toUInt32(number % 100))), round(quantileDD(0.01, 0.5)(toUInt32(number % 100)), 2) FROM numbers(200);
SELECT 'UInt64', toTypeName(quantileDD(0.01, 0.5)(toUInt64(number % 100))), round(quantileDD(0.01, 0.5)(toUInt64(number % 100)), 2) FROM numbers(200);
SELECT 'Int8', toTypeName(quantileDD(0.01, 0.5)(toInt8(number % 100))), round(quantileDD(0.01, 0.5)(toInt8(number % 100)), 2) FROM numbers(200);
SELECT 'Int16', toTypeName(quantileDD(0.01, 0.5)(toInt16(number % 100))), round(quantileDD(0.01, 0.5)(toInt16(number % 100)), 2) FROM numbers(200);
SELECT 'Int32', toTypeName(quantileDD(0.01, 0.5)(toInt32(number % 100))), round(quantileDD(0.01, 0.5)(toInt32(number % 100)), 2) FROM numbers(200);
SELECT 'Int64', toTypeName(quantileDD(0.01, 0.5)(toInt64(number % 100))), round(quantileDD(0.01, 0.5)(toInt64(number % 100)), 2) FROM numbers(200);
SELECT 'Float32', toTypeName(quantileDD(0.01, 0.5)(toFloat32(number % 100))), round(quantileDD(0.01, 0.5)(toFloat32(number % 100)), 2) FROM numbers(200);
SELECT 'Float64', toTypeName(quantileDD(0.01, 0.5)(toFloat64(number % 100))), round(quantileDD(0.01, 0.5)(toFloat64(number % 100)), 2) FROM numbers(200);

SELECT 'Date and DateTime keep the argument type, so the answer is a date / a timestamp';
SELECT 'Date', toTypeName(quantileDD(0.01, 0.5)(toDate(number))), quantileDD(0.01, 0.5)(toDate(number)) FROM numbers(200);
SELECT 'DateTime', toTypeName(quantileDD(0.01, 0.5)(toDateTime(number, 'UTC'))), quantileDD(0.01, 0.5)(toDateTime(number, 'UTC')) FROM numbers(200);

SELECT 'quantilesDD dispatches on the argument type the same way and wraps the result in an array';
SELECT 'Int16', toTypeName(quantilesDD(0.01, 0.25, 0.75)(toInt16(number % 100))), arrayMap(x -> round(x, 2), quantilesDD(0.01, 0.25, 0.75)(toInt16(number % 100))) FROM numbers(200);
SELECT 'Date', toTypeName(quantilesDD(0.01, 0.25, 0.75)(toDate(number))), quantilesDD(0.01, 0.25, 0.75)(toDate(number)) FROM numbers(200);

-- A quantileDD state over no argument at all: the factory refuses it before it looks at a type.
SELECT toTypeName(CAST('' AS AggregateFunction(quantileDD(0.01, 0.5)))); -- { serverError TOO_FEW_ARGUMENTS_FOR_FUNCTION }
SELECT toTypeName(CAST('' AS AggregateFunction(quantilesDD(0.01, 0.25, 0.75)))); -- { serverError TOO_FEW_ARGUMENTS_FOR_FUNCTION }

-- Types outside the documented list are rejected, including the wider date type and the decimal
-- types that the other quantile* functions do accept.
SELECT quantileDD(0.01, 0.5)(toString(number)) FROM numbers(10); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT quantileDD(0.01, 0.5)(toDate32(number)) FROM numbers(10); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT quantilesDD(0.01, 0.25, 0.75)(toDecimal32(number, 2)) FROM numbers(10); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
