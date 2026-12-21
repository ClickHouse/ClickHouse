-- A conversion of a NULL row returns NULL, whatever value `if` or `nullIf` leaves under the NULL.

SELECT '-- float to integer';
SELECT CAST(if(number = 0, NULL, nan) AS Nullable(Int32)), toInt64(if(number = 0, NULL, inf)), toInt16(if(number = 0, NULL, nan)), toUInt8(if(number = 0, NULL, -inf)) FROM numbers(1);
SELECT CAST(if(number = 0, NULL, nan) AS Nullable(Int32)) FROM numbers(2); -- { serverError CANNOT_CONVERT_TYPE }

SELECT '-- to a date and a time';
SELECT toDate(if(number = 0, NULL, nan)), toDateTime(if(number = 0, NULL, nan)), CAST(if(number = 0, NULL, nan) AS Nullable(DateTime64(3))) FROM numbers(1);
SELECT toDateTime(if(number = 0, NULL, nan)) FROM numbers(2); -- { serverError CANNOT_CONVERT_TYPE }
SELECT CAST(if(number = 0, NULL, 1e100) AS Nullable(Date)), toDateTime(if(number = 0, NULL, toInt64(9223372036854775807))) FROM numbers(1) SETTINGS date_time_overflow_behavior = 'throw';
SELECT CAST(if(number = 0, NULL, 1e100) AS Nullable(Date)) FROM numbers(2) SETTINGS date_time_overflow_behavior = 'throw'; -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }

SELECT '-- to a decimal';
SELECT CAST(nullIf(toInt64(2147483648), 2147483648) AS Nullable(Decimal32(0)));
SELECT CAST(nullIf(materialize(toInt64(2147483648)), 2147483648) AS Nullable(Decimal32(0)));
SELECT CAST(if(number = 0, NULL, 1e100) AS Nullable(Decimal32(2))), toDecimal64(if(number = 0, NULL, nan), 2) FROM numbers(1);
SELECT CAST(if(number = 0, NULL, toDecimal128('99999999999999999999', 2)) AS Nullable(Decimal32(2))), CAST(if(number = 0, NULL, toInt256(1e70)) AS Nullable(Decimal256(2))) FROM numbers(1);
SELECT CAST(if(number = 0, NULL, 1e100) AS Nullable(Decimal32(2))) FROM numbers(2); -- { serverError DECIMAL_OVERFLOW }

SELECT '-- from a decimal and a DateTime64';
SELECT CAST(if(number = 0, NULL, toDecimal128('99999999999999999999', 2)) AS Nullable(Int32)), toInt8(if(number = 0, NULL, toDateTime64('2200-01-01 00:00:00', 3, 'UTC'))) FROM numbers(1);
SELECT CAST(if(number = 0, NULL, toDecimal128('99999999999999999999', 2)) AS Nullable(Int32)) FROM numbers(2); -- { serverError DECIMAL_OVERFLOW }

SELECT '-- from a date and a time';
SELECT CAST(if(number = 0, NULL, toDateTime64('2299-12-31 23:59:59', 3, 'UTC')) AS Nullable(Date)), toDateTime(if(number = 0, NULL, toDate32('2299-12-31')), 'UTC') FROM numbers(1) SETTINGS date_time_overflow_behavior = 'throw';
SELECT CAST(if(number = 0, NULL, toDecimal256(1e70, 2)) AS Nullable(DateTime64(3, 'UTC'))), CAST(if(number = 0, NULL, toDecimal128('99999999999999999999999999999999999', 2)) AS Nullable(Time64(3))) FROM numbers(1) SETTINGS date_time_overflow_behavior = 'throw', enable_time_time64_type = 1;
SELECT CAST(if(number = 0, NULL, toDecimal256(1e70, 2)) AS Nullable(DateTime64(3, 'UTC'))) FROM numbers(2) SETTINGS date_time_overflow_behavior = 'throw'; -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }

SELECT '-- a NULL is not converted, even zero in a time zone west of UTC';
SELECT CAST(if(number = 0, NULL, toDateTime64('2024-01-01 12:00:00', 3, 'America/New_York')) AS Nullable(Date)), toDate(if(number = 0, NULL, toDateTime64('2024-01-02 00:00:00', 3, 'America/Los_Angeles'))) FROM numbers(2) SETTINGS date_time_overflow_behavior = 'throw';

SELECT '-- Time64, Enum, Interval and IPv6 sources, and an Enum target';
SELECT toTime64(if(number = 0, NULL, addSeconds(toTime64('00:00:00', 0), 4000000)), 0) FROM numbers(1) SETTINGS date_time_overflow_behavior = 'throw', enable_time_time64_type = 1;
SELECT CAST(if(number = 0, NULL, addSeconds(toTime64('00:00:00', 0), 10000000000)) AS Nullable(DateTime64(9, 'UTC'))), toDateTime64(if(number = 0, NULL, addSeconds(toTime64('00:00:00', 0), 10000000000)), 9, 'UTC') FROM numbers(1) SETTINGS enable_time_time64_type = 1;
SELECT toDateTime(if(number = 0, NULL, CAST('negative' AS Enum8('negative' = -1))), 'UTC') FROM numbers(1) SETTINGS date_time_overflow_behavior = 'throw';
SELECT CAST(if(number = 0, NULL, nan) AS Nullable(Enum8('x' = 1))) FROM numbers(1) SETTINGS check_conversion_from_numbers_to_enum = 0;
SELECT CAST(if(number = 0, NULL, nan) AS Nullable(Enum8('x' = 1))) FROM numbers(2) SETTINGS check_conversion_from_numbers_to_enum = 0; -- { serverError CANNOT_CONVERT_TYPE }
SELECT CAST(if(number = 0, NULL, nan) AS Nullable(IntervalSecond)), toIPv4(if(number = 0, NULL, toIPv6('::1'))), CAST(if(number = 0, NULL, toIPv6('::1')) AS Nullable(IPv4)) FROM numbers(1);
SELECT CAST(if(number = 0, NULL, nan) AS Nullable(IntervalSecond)) FROM numbers(2); -- { serverError CANNOT_CONVERT_TYPE }
SELECT toIPv4(if(number = 0, NULL, toIPv6('::1'))) FROM numbers(2); -- { serverError CANNOT_CONVERT_TYPE }

SELECT '-- the text under a NULL is not parsed';
SELECT CAST(nullIf(toFixedString(x, 3), toFixedString('bad', 3)) AS Nullable(Int32)), CAST(nullIf(x, 'bad') AS Nullable(IntervalSecond)) FROM (SELECT arrayJoin(['123', 'bad']) AS x) ORDER BY x;
SELECT CAST(nullIf(toFixedString(x, 3), toFixedString('bad', 3)) AS Nullable(Int32)) FROM (SELECT arrayJoin(['123', 'xyz']) AS x); -- { serverError CANNOT_PARSE_TEXT }

SELECT '-- a JSON under a NULL';
SELECT CAST(nullIf(CAST(x AS JSON(a String)), CAST('{"a":"bad"}' AS JSON(a String))) AS Nullable(JSON(a Date))) FROM (SELECT arrayJoin(['{"a":"2024-01-01"}', '{"a":"bad"}']) AS x) ORDER BY x SETTINGS json_use_optimized_type_conversion = 1;
SELECT CAST(nullIf(CAST(x AS JSON), CAST('{"a":"bad"}' AS JSON)) AS Nullable(JSON(a Date))) FROM (SELECT arrayJoin(['{"a":"2024-01-01"}', '{"a":"bad"}']) AS x) ORDER BY x SETTINGS json_use_optimized_type_conversion = 1;
SELECT CAST(nullIf(CAST(x AS JSON(max_dynamic_paths = 0)), CAST('{"a":"bad"}' AS JSON(max_dynamic_paths = 0))) AS Nullable(JSON(max_dynamic_paths = 0, a Date))) FROM (SELECT arrayJoin(['{"a":"2024-01-01"}', '{"a":"bad"}']) AS x) ORDER BY x SETTINGS json_use_optimized_type_conversion = 1;
SELECT CAST(nullIf(CAST(x AS JSON(a String)), CAST('{"a":"bad"}' AS JSON(a String))) AS Nullable(JSON(a Date))) FROM (SELECT arrayJoin(['{"a":"2024-01-01"}', '{"a":"xyz"}']) AS x) SETTINGS json_use_optimized_type_conversion = 1; -- { serverError CANNOT_PARSE_DATE }

SELECT '-- the rows that are not NULL';
SELECT CAST(if(number % 2 = 0, NULL, number + 0.5) AS Nullable(Int32)), toDecimal32(if(number % 2 = 0, NULL, number * 1.5), 1) FROM numbers(4);

SELECT '-- a value under a NULL in a table';
DROP TABLE IF EXISTS t_nan_under_null;
CREATE TABLE t_nan_under_null (a Nullable(Float64)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_nan_under_null VALUES (nan), (444);
ALTER TABLE t_nan_under_null UPDATE a = NULL WHERE isNaN(a) SETTINGS mutations_sync = 2;
SELECT CAST(a AS Nullable(Int64)), toInt64(a) FROM t_nan_under_null ORDER BY a;
DROP TABLE t_nan_under_null;
