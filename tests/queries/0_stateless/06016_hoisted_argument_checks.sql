-- Functions that check their arguments in a separate pass over the column, so that the conversion loop has no exit per row.
-- The values at the bounds pass the check, the first value outside them fails it.

SELECT 'accurateCast';
SELECT accurateCast(x, 'Int32') FROM (SELECT arrayJoin([toInt64(-2147483648), 0, 2147483647]) AS x);
SELECT accurateCast(materialize(toInt64(2147483648)), 'Int32'); -- { serverError CANNOT_CONVERT_TYPE }
SELECT accurateCast(materialize(toInt64(-2147483649)), 'Int32'); -- { serverError CANNOT_CONVERT_TYPE }
SELECT accurateCast(x, 'UInt32') FROM (SELECT arrayJoin([toInt64(0), 4294967295]) AS x);
SELECT accurateCast(materialize(toInt64(-1)), 'UInt32'); -- { serverError CANNOT_CONVERT_TYPE }
SELECT accurateCast(x, 'UInt16') FROM (SELECT arrayJoin([toInt32(0), 65535]) AS x);
SELECT accurateCast(materialize(toInt32(65536)), 'UInt16'); -- { serverError CANNOT_CONVERT_TYPE }
SELECT accurateCast(x, 'Int64') FROM (SELECT arrayJoin([toUInt64(0), 9223372036854775807]) AS x);
SELECT accurateCast(materialize(toUInt64(9223372036854775808)), 'Int64'); -- { serverError CANNOT_CONVERT_TYPE }
SELECT accurateCast(x, 'Int8') FROM (SELECT arrayJoin([toInt64(-128), 127]) AS x);
SELECT accurateCast(materialize(toInt64(128)), 'Int8'); -- { serverError CANNOT_CONVERT_TYPE }
SELECT sum(accurateCast(toInt64(number) - 500, 'Int16')) FROM numbers(1000);

SELECT 'bitShiftLeft, bitShiftRight';
SELECT bitShiftLeft(materialize(toUInt64(1)), s), bitShiftRight(materialize(toUInt64(-1)), s) FROM (SELECT arrayJoin([toInt64(0), 1, 63, 64, 100]) AS s);
SELECT bitShiftLeft(toUInt64(1), s), bitShiftRight(toUInt64(-1), s) FROM (SELECT arrayJoin([toInt64(0), 1, 63, 64, 100]) AS s);
SELECT bitShiftLeft(materialize(toUInt64(1)), toInt64(number) - 1) FROM numbers(3); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT bitShiftLeft(toUInt64(1), toInt64(number) - 1) FROM numbers(3); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT bitShiftRight(materialize(toUInt64(1)), toInt64(number) - 1) FROM numbers(3); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT bitShiftRight(toUInt64(1), toInt64(number) - 1) FROM numbers(3); -- { serverError ARGUMENT_OUT_OF_BOUND }

SELECT 'toUnixTimestamp64';
SELECT toUnixTimestamp64Nano(toDateTime64(9223372036 - number, 0, 'UTC')) FROM numbers(3);
SELECT toUnixTimestamp64Nano(toDateTime64(9223372035 + number, 0, 'UTC')) FROM numbers(3); -- { serverError DECIMAL_OVERFLOW }
SELECT toUnixTimestamp64Nano(toDateTime64(-2208988800 + number, 0, 'UTC')) FROM numbers(2);
SELECT toUnixTimestamp64Milli(toDateTime64(number - 1, 3, 'UTC')), toUnixTimestamp64Second(toDateTime64(number - 1, 3, 'UTC')) FROM numbers(3);

SELECT 'addDays';
SELECT addDays(materialize(toDate('2020-01-01')), toUInt64(number)) FROM numbers(3);
SELECT addDays(toDate('2020-01-01'), toUInt64(number)) FROM numbers(3);
SELECT addDays(materialize(toDate('2020-01-01')), toUInt64(9223372036854775807) - number) FROM numbers(2) FORMAT Null;
SELECT addDays(toDate('2020-01-01'), toUInt64(9223372036854775807) - number) FROM numbers(2) FORMAT Null;
SELECT addDays(materialize(toDate('2020-01-01')), toUInt64(9223372036854775807) + number) FROM numbers(2); -- { serverError DECIMAL_OVERFLOW }
SELECT addDays(toDate('2020-01-01'), toUInt64(9223372036854775807) + number) FROM numbers(2); -- { serverError DECIMAL_OVERFLOW }
SELECT addDays(toDate('2020-01-01'), if(number = 1, nan, 1.)) FROM numbers(2); -- { serverError DECIMAL_OVERFLOW }

SELECT 'fromDaysSinceYearZero';
SELECT fromDaysSinceYearZero(toInt32(739136) + toInt32(number)), fromDaysSinceYearZero32(toInt64(739136) - toInt64(number)) FROM numbers(2);
SELECT fromDaysSinceYearZero(toInt8(number)), fromDaysSinceYearZero32(toInt16(number)) FROM numbers(1);
SELECT fromDaysSinceYearZero(739136 - toInt64(number) * 400000) FROM numbers(4); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT fromDaysSinceYearZero32(toInt8(number) - 1) FROM numbers(2); -- { serverError ARGUMENT_OUT_OF_BOUND }

SELECT 'ForEach';
SELECT sumForEach(arr) FROM (SELECT range(number % 5) AS arr FROM numbers(20));
SELECT argMaxForEach(a, b) FROM (SELECT range(number % 4) AS a, arrayMap(x -> x * number, range(number % 4)) AS b FROM numbers(12));
SELECT argMaxForEach(a, b) FROM (SELECT [1, 2] AS a, range(number) AS b FROM numbers(3)); -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }
SELECT finalizeAggregation(state) FROM (SELECT sumForEachState(range(number)) AS state FROM numbers(4) GROUP BY number % 2 ORDER BY number % 2);

SELECT 'Hash table growth';
SELECT count(), uniqExact(s) FROM (SELECT toString(number % 100000) AS s FROM numbers(300000) GROUP BY s);
SELECT count(), uniqExact(k) FROM (SELECT number % 100000 AS k FROM numbers(300000) GROUP BY k);
SELECT count() FROM (SELECT toString(number % 1000) AS s, number % 7 AS k FROM numbers(30000) GROUP BY s, k);
SELECT count() FROM (SELECT toLowCardinality(toString(number % 5000)) AS s FROM numbers(30000) GROUP BY s);
