-- The states of `argMin` and `argMax` with fixed-size results and values, as written by older versions.
SELECT hex(argMaxState(toUInt32(number), toDate32('1960-01-01') + number)) FROM numbers(5);
SELECT hex(argMinState(toDateTime64(number, 3, 'UTC'), toInt64(10 - number))) FROM numbers(5);
SELECT hex(argMaxState(toDate32('1960-01-01') + number, toDateTime64(number, 3, 'UTC'))) FROM numbers(5);
SELECT hex(argMinState(toDecimal64(number, 2), toFloat64(number))) FROM numbers(5);

SELECT finalizeAggregation(CAST(unhex('010400000001BFF1FFFF') AS AggregateFunction(argMax, UInt32, Date32)));
SELECT finalizeAggregation(CAST(unhex('01A00F000000000000010600000000000000') AS AggregateFunction(argMin, DateTime64(3, 'UTC'), Int64)));
SELECT finalizeAggregation(CAST(unhex('01BFF1FFFF01A00F000000000000') AS AggregateFunction(argMax, Date32, DateTime64(3, 'UTC'))));
SELECT finalizeAggregation(CAST(unhex('010000000000000000010000000000000000') AS AggregateFunction(argMin, Decimal(18, 2), Float64)));
