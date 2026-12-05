-- Trino `date_trunc('week', x)` starts weeks on Monday whatever `week_functions_starting_day` is, with the result type
-- of `dateTrunc`.

SET session_timezone = 'UTC';

SELECT 'native dateTrunc, auto';
SELECT dateTrunc('week', toDate('1970-01-01')), dateTrunc('week', toDate('1970-01-04')), dateTrunc('week', toDate('1970-01-05')),
    dateTrunc('week', toDate('2024-01-03')), dateTrunc('week', toDate('2024-01-07')), dateTrunc('week', toDate('2024-01-08'));

SELECT 'Trino date_trunc, weeks from Sunday';
SET week_functions_starting_day = 'sunday';
SET enable_trino_dialect = 1;
SET dialect = 'trino';
SELECT date_trunc('week', DATE '1970-01-01'), date_trunc('week', DATE '1970-01-04'), date_trunc('week', DATE '1970-01-05'),
    date_trunc('week', DATE '2024-01-03'), date_trunc('week', DATE '2024-01-07'), date_trunc('week', DATE '2024-01-08');
SELECT date_trunc('WEEK', DATE '2024-01-07') AS w, date_trunc('week', TIMESTAMP '2024-01-07 10:00:00');
SELECT toTypeName(date_trunc('week', DATE '2024-01-07')) = toTypeName(date_trunc('month', DATE '2024-01-07')),
    toTypeName(date_trunc('week', TIMESTAMP '2024-01-07 10:00:00')) = toTypeName(date_trunc('month', TIMESTAMP '2024-01-07 10:00:00'));
-- With the time zone argument of the native `dateTrunc`: 22:00 UTC on Sunday 2024-01-07 is 03:45 on Monday 2024-01-08 in
-- Kathmandu. `dateTrunc` in camel case is the native function, which is not rewritten and follows the setting.
SELECT date_trunc('week', TIMESTAMP '2024-01-07 22:00:00', 'Asia/Kathmandu'), dateTrunc('week', TIMESTAMP '2024-01-07 22:00:00', 'Asia/Kathmandu'),
    date_trunc('week', toDateTime64('2024-01-07 22:00:00', 3), 'Asia/Kathmandu');
SELECT toTypeName(date_trunc('week', TIMESTAMP '2024-01-07 22:00:00', 'Asia/Kathmandu')) = toTypeName(dateTrunc('week', TIMESTAMP '2024-01-07 22:00:00', 'Asia/Kathmandu')),
    toTypeName(date_trunc('week', toDateTime64('2024-01-07 22:00:00', 3), 'Asia/Kathmandu')) = toTypeName(dateTrunc('week', toDateTime64('2024-01-07 22:00:00', 3), 'Asia/Kathmandu'));
-- The other units are unchanged.
SELECT date_trunc('month', DATE '2024-01-17');
SET dialect = 'clickhouse';

SELECT 'Trino date_trunc, weeks before the range of Date';
SET dialect = 'trino';
-- Wednesday 1900-01-03 is in the week of Monday 1900-01-01, and Sunday 1969-12-28 in the week of Monday 1969-12-22: the
-- result keeps the extended type that `dateTrunc` returns, whatever `enable_extended_results_for_datetime_functions` is.
SELECT date_trunc('week', TIMESTAMP '1900-01-03 00:00:00.000'), date_trunc('week', toDate32('1900-01-03')),
    date_trunc('week', toDateTime64('1900-01-03 12:00:00', 3), 'UTC');
SELECT date_trunc('week', toDate32('1969-12-28')), date_trunc('week', toDateTime64('1969-12-28 23:59:59.999', 3));
SELECT toTypeName(date_trunc('week', TIMESTAMP '1900-01-03 00:00:00.000')), toTypeName(date_trunc('week', toDate32('1900-01-03')));
SET dialect = 'clickhouse';

SELECT 'Trino date_trunc, a unit that is not a literal';
SET param_unit = 'week';
SET dialect = 'trino';
-- Sunday 2024-01-07 is in the week of Monday 2024-01-01 also when only the analyzer resolves the unit to a constant.
SELECT date_trunc(concat('we', 'ek'), DATE '2024-01-07'), date_trunc(upper('week'), DATE '2024-01-07'), date_trunc({unit:String}, DATE '2024-01-07');
SELECT date_trunc(concat('mo', 'nth'), DATE '2024-01-17'), date_trunc(concat('da', 'y'), TIMESTAMP '2024-01-17 10:00:00');
SET dialect = 'clickhouse';
