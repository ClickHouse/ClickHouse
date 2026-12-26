-- Merging `simpleLinearRegression` states must throw when the number of rows does not fit into UInt64, instead of wrapping it.

-- Counts that still fit (up to 2^63 by multiplying, exactly 2^64 - 1 by merging) do not change the result.
SELECT finalizeAggregation(multiply(s, toUInt64(2305843009213693952))) = finalizeAggregation(s) FROM (SELECT simpleLinearRegressionState(number, 2 * number + 1) AS s FROM numbers(4));
SELECT simpleLinearRegressionMerge(s) FROM (SELECT multiply(simpleLinearRegressionState(number, 2 * number + 1), toUInt64(2305843009213693952)) AS s FROM numbers(4) GROUP BY number % 2);
SELECT simpleLinearRegressionMerge(s) FROM (SELECT CAST(unhex('0000000000000080000000000000F03F000000000000F03F000000000000F03F000000000000F03F'), 'AggregateFunction(simpleLinearRegression, Float64, Float64)') AS s UNION ALL SELECT CAST(unhex('FFFFFFFFFFFFFF7F000000000000F03F000000000000F03F000000000000F03F000000000000F03F'), 'AggregateFunction(simpleLinearRegression, Float64, Float64)'));

-- Counts past 2^64.
SELECT finalizeAggregation(multiply(s, toUInt64(4611686018427387904))) FROM (SELECT simpleLinearRegressionState(number, 2 * number + 1) AS s FROM numbers(4)); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT finalizeAggregation(multiply(s, toUInt64(9223372036854775809))) FROM (SELECT simpleLinearRegressionState(number, 2 * number + 1) AS s FROM numbers(5)); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT simpleLinearRegressionMerge(s) FROM (SELECT multiply(simpleLinearRegressionState(number, 2 * number + 1), toUInt64(4611686018427387904)) AS s FROM numbers(4) GROUP BY number % 2); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT simpleLinearRegressionMerge(s) FROM (SELECT CAST(unhex('0000000000000080000000000000F03F000000000000F03F000000000000F03F000000000000F03F'), 'AggregateFunction(simpleLinearRegression, Float64, Float64)') AS s UNION ALL SELECT CAST(unhex('0000000000000080000000000000F03F000000000000F03F000000000000F03F000000000000F03F'), 'AggregateFunction(simpleLinearRegression, Float64, Float64)')); -- { serverError ARGUMENT_OUT_OF_BOUND }
