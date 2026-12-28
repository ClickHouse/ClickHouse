-- Every argument type that quantileExactHigh accepts, and the error for an unsupported one.
-- Expected behaviour: the FunctionDocumentation block in
-- src/AggregateFunctions/AggregateFunctionQuantileExactHigh.cpp. It documents the argument as
-- "(U)Int*", "Float*", "Decimal*", "Date", "DateTime" or "DateTime64", the returned value as
-- "the quantile of the specified level. For numeric data types the output format matches the
-- input format.", and the example SELECT quantileExactHigh(number) FROM numbers(10) as 5.
-- At the default level 0.5 the function returns the element at index level * size_of_array of
-- the sorted array, so over 0..9 it returns 5 and over 0, 0.25, .., 2.25 it returns 1.25.

SELECT 'unsigned and signed integers of every width';
SELECT 'UInt8'  AS arg, quantileExactHigh(toUInt8(number))  AS q, toTypeName(q) AS result_type FROM numbers(10);
SELECT 'UInt16' AS arg, quantileExactHigh(toUInt16(number)) AS q, toTypeName(q) AS result_type FROM numbers(10);
SELECT 'UInt32' AS arg, quantileExactHigh(toUInt32(number)) AS q, toTypeName(q) AS result_type FROM numbers(10);
SELECT 'UInt64' AS arg, quantileExactHigh(toUInt64(number)) AS q, toTypeName(q) AS result_type FROM numbers(10);
SELECT 'Int8'   AS arg, quantileExactHigh(toInt8(number))   AS q, toTypeName(q) AS result_type FROM numbers(10);
SELECT 'Int16'  AS arg, quantileExactHigh(toInt16(number))  AS q, toTypeName(q) AS result_type FROM numbers(10);
SELECT 'Int32'  AS arg, quantileExactHigh(toInt32(number))  AS q, toTypeName(q) AS result_type FROM numbers(10);
SELECT 'Int64'  AS arg, quantileExactHigh(toInt64(number))  AS q, toTypeName(q) AS result_type FROM numbers(10);

SELECT 'floats';
SELECT 'Float32' AS arg, quantileExactHigh(toFloat32(number / 4)) AS q, toTypeName(q) AS result_type FROM numbers(10);
SELECT 'Float64' AS arg, quantileExactHigh(toFloat64(number / 4)) AS q, toTypeName(q) AS result_type FROM numbers(10);

SELECT 'decimals of every width';
SELECT 'Decimal32'  AS arg, quantileExactHigh(toDecimal32(number / 4, 2))  AS q, toTypeName(q) AS result_type FROM numbers(10);
SELECT 'Decimal64'  AS arg, quantileExactHigh(toDecimal64(number / 4, 2))  AS q, toTypeName(q) AS result_type FROM numbers(10);
SELECT 'Decimal128' AS arg, quantileExactHigh(toDecimal128(number / 4, 2)) AS q, toTypeName(q) AS result_type FROM numbers(10);
SELECT 'Decimal256' AS arg, quantileExactHigh(toDecimal256(number / 4, 2)) AS q, toTypeName(q) AS result_type FROM numbers(10);
SELECT 'Decimal512' AS arg, quantileExactHigh(toDecimal512(number / 4, 2)) AS q, toTypeName(q) AS result_type FROM numbers(10);

SELECT 'Date, DateTime and DateTime64 keep their type and their time zone';
SELECT 'Date' AS arg, quantileExactHigh(toDate('2020-01-01') + number) AS q, toTypeName(q) AS result_type FROM numbers(10);
SELECT 'DateTime' AS arg, quantileExactHigh(toDateTime('2020-01-01 00:00:00', 'UTC') + number) AS q, toTypeName(q) AS result_type FROM numbers(10);
SELECT 'DateTime64' AS arg, quantileExactHigh(toDateTime64('2020-01-01 00:00:00.500', 3, 'UTC') + number) AS q, toTypeName(q) AS result_type FROM numbers(10);

SELECT 'an argument of any other type is rejected';
SELECT quantileExactHigh(materialize('a')) FROM numbers(1); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
