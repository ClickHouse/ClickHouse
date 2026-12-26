-- Regression test: parsing datetime strings with many fractional digits must not cause
-- signed integer overflow (UB) in readDecimalNumber. Fractional digits are capped at
-- digits10 of the result type (Int64::digits10 = 18).

-- 18 fractional digits (at the cap) - parses without truncation
SELECT parseDateTime64BestEffort('1596752940.123456789012345678', 6, 'UTC');
SELECT parseDateTime64BestEffort('100000000.123456789012345678', 6, 'UTC');
SELECT parseDateTime64BestEffort('2020-08-07 01:29:00.123456789012345678', 6, 'UTC');

-- 19 fractional digits with a value that overflows Int64 without the cap:
-- readDecimalNumber processes chunks 4+4+4+4+3; at the last step
-- 9999999999999999 * 1000 overflows Int64, previously causing UB.
-- With the fix the digit count is capped to 18 (chunk 4+4+4+4+2) and the
-- 19th digit is silently dropped.
SELECT parseDateTime64BestEffort('1596752940.9999999999999999999', 6, 'UTC');
SELECT parseDateTime64BestEffort('100000000.9999999999999999999', 6, 'UTC');
SELECT parseDateTime64BestEffort('2020-08-07 01:29:00.9999999999999999999', 6, 'UTC');

-- 20+ fractional digits: the digits out of precision are skipped
SELECT parseDateTime64BestEffortOrNull('1596752940.12345678901234567890', 6, 'UTC');
SELECT parseDateTime64BestEffortOrNull('100000000.12345678901234567890', 6, 'UTC');
SELECT parseDateTime64BestEffortOrNull('2020-08-07 01:29:00.12345678901234567890', 6, 'UTC');

-- https://github.com/ClickHouse/ClickHouse/issues/142416
SELECT parseDateTime64BestEffortOrNull('2020-01-01 00:00:00.1234567890123456789Z', 6, 'UTC'), parseDateTime64BestEffortOrNull('2020-01-01 00:00:00.12345678901234567890Z', 6, 'UTC');
SELECT parseDateTime64BestEffort('2020-01-01 00:00:00.12345678901234567890Z', 6, 'UTC');
SELECT parseDateTime64BestEffortOrZero('2020-01-01T00:00:00.123456789012345678901234567890+01:00', 6, 'UTC');
SELECT parseDateTime64BestEffort('2020-01-01 00:00:00.12345678901234567890 +01:00', 9, 'UTC');
SELECT parseDateTime64BestEffortUS('01/02/2020 00:00:00.12345678901234567890Z', 6, 'UTC');
SELECT parseDateTimeBestEffort('2020-01-01 00:00:00.12345678901234567890Z', 'UTC');
SELECT parseDateTimeBestEffortOrNull('2020-01-01 00:00:00.12345678901234567890', 'UTC');
SELECT parseDateTime64BestEffort('1596752940.123456789012345678901234567890', 9, 'UTC');
-- A time without a date: the digits out of precision are not the day of month.
SELECT formatDateTime(parseDateTime64BestEffort('12:34:56.12345678901234567895', 6, 'UTC'), '%m-%d %H:%i:%S.%f');
SELECT formatDateTime(parseDateTime64BestEffort('12:34:56.123456789012345678915', 6, 'UTC'), '%m-%d %H:%i:%S.%f');
-- A 20-digit integer is still not a timestamp.
SELECT parseDateTime64BestEffortOrNull('16000000001234567890', 9, 'UTC');
SELECT CAST('2020-01-01 00:00:00.12345678901234567890Z' AS DateTime64(6, 'UTC')) SETTINGS cast_string_to_date_time_mode = 'best_effort';
SELECT d FROM format(JSONEachRow, 'd DateTime64(6, \'UTC\')', '{"d":"2020-01-01 00:00:00.12345678901234567890Z"}') SETTINGS date_time_input_format = 'best_effort';
SELECT toTypeName(d) FROM format(JSONEachRow, '{"d":"2020-01-01 00:00:00.12345678901234567890"}') SETTINGS date_time_input_format = 'best_effort', schema_inference_make_columns_nullable = 0, input_format_try_infer_datetimes = 1, input_format_try_infer_datetimes_only_datetime64 = 0;
