-- Conversions of whole days and whole seconds to `DateTime64` and `Time64` multiply by the scale with a plain multiplication,
-- because the product cannot reach the end of `Int64`. These are the ends of the ranges of the sources, where it would overflow first,
-- at the largest scale and in the time zones with the largest offsets.

SET session_timezone = 'UTC';
SET enable_time_time64_type = 1;
SET date_time_overflow_behavior = 'ignore';

SELECT 'Date to DateTime64';
SELECT d,
    toDateTime64(d, 9, 'UTC') AS a, toUnixTimestamp64Nano(a),
    toDateTime64(d, 9, 'Etc/GMT+12') AS b, toUnixTimestamp64Nano(b),
    toDateTime64(d, 9, 'Pacific/Kiritimati') AS c, toUnixTimestamp64Nano(c),
    toDateTime64(d, 0, 'UTC') AS e, toUnixTimestamp64Second(e)
FROM (SELECT toDate(arrayJoin([0, 1, 49709, 49710, 65534, 65535])) AS d);

SELECT 'DateTime to DateTime64';
SELECT t,
    toDateTime64(t, 9, 'UTC') AS a, toUnixTimestamp64Nano(a),
    toDateTime64(t, 3, 'Asia/Kolkata') AS b, toUnixTimestamp64Milli(b),
    toDateTime64(t, 0, 'UTC') AS c, toUnixTimestamp64Second(c)
FROM (SELECT toDateTime(arrayJoin([0, 1, 2147483647, 2147483648, 4294967295]), 'UTC') AS t);

SELECT 'Date32 to DateTime64';
SELECT d,
    toDateTime64(d, 9, 'UTC') AS a, toUnixTimestamp64Nano(a),
    toDateTime64(d, 8, 'UTC') AS b,
    toDateTime64(d, 0, 'UTC') AS c, toUnixTimestamp64Second(c)
FROM (SELECT toDate32(arrayJoin(['0000-01-01', '1677-09-21', '1677-09-22', '1900-01-01', '1970-01-01', '2262-04-11', '2262-04-12', '2299-12-31', '9999-12-31'])) AS d);

SELECT 'Date32 to DateTime64, saturate';
SELECT d, toDateTime64(d, 9, 'UTC') AS a, toUnixTimestamp64Nano(a)
FROM (SELECT toDate32(arrayJoin(['0000-01-01', '1677-09-21', '1677-09-22', '2262-04-11', '2262-04-12', '9999-12-31'])) AS d)
SETTINGS date_time_overflow_behavior = 'saturate';

SELECT 'Date32 to DateTime64, throw';
SELECT d, toDateTime64(d, 9, 'UTC') AS a, toUnixTimestamp64Nano(a)
FROM (SELECT toDate32(arrayJoin(['1677-09-22', '2262-04-11'])) AS d)
SETTINGS date_time_overflow_behavior = 'throw';
SELECT toDateTime64(materialize(toDate32('2262-04-12')), 9, 'UTC') SETTINGS date_time_overflow_behavior = 'throw'; -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT toDateTime64(materialize(toDate32('1677-09-21')), 9, 'UTC') SETTINGS date_time_overflow_behavior = 'throw'; -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT toDateTime64(materialize(toDate32('9999-12-31')), 8, 'UTC') SETTINGS date_time_overflow_behavior = 'throw'; -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }

SELECT 'Time to DateTime64 and Time64';
SELECT t, toDateTime64(t, 9, 'UTC') AS a, toUnixTimestamp64Nano(a), toTime64(t, 9) AS b, toTime64(t, 0) AS c
FROM (SELECT toTime(arrayJoin([-3599999, -1, 0, 1, 3599999])) AS t);

SELECT 'Numbers to Time64';
SELECT n, toTime64(n, 9), toTime64(n, 0)
FROM (SELECT arrayJoin([-9223372036854775808, -3600000, -3599999, 0, 3599999, 3600000, 9223372036854775807]) AS n);
SELECT n, toTime64(n, 9), toTime64(n, 0)
FROM (SELECT arrayJoin([0, 3599999, 3600000, 18446744073709551615]) AS n);

SELECT 'DateTime to Time64';
SELECT t, toTime64(t, 9), toTime64(toTimeZone(t, 'Pacific/Kiritimati'), 9), toTime64(toTimeZone(t, 'Etc/GMT+12'), 9)
FROM (SELECT toDateTime(arrayJoin([0, 43199, 43200, 86399, 4294967295]), 'UTC') AS t);

SELECT 'Comparison of Date and DateTime with a constant DateTime64';
SELECT d,
    d >= toDateTime64('2149-06-06 00:00:00', 9, 'UTC'),
    d = toDateTime64('2149-06-06 00:00:00', 9, 'UTC'),
    d > toDateTime64('2149-06-05 23:59:59.999999999', 9, 'UTC'),
    d < toDateTime64('1970-01-01 00:00:00.000000001', 9, 'UTC'),
    d <= toDateTime64('1969-12-31 23:59:59.999999999', 9, 'UTC')
FROM (SELECT toDate(arrayJoin([0, 65535])) AS d);
SELECT t,
    t >= toDateTime64('2106-02-07 06:28:15', 9, 'UTC'),
    t = toDateTime64('2106-02-07 06:28:15', 9, 'UTC'),
    t > toDateTime64('2106-02-07 06:28:14.999999999', 9, 'UTC'),
    t < toDateTime64('1970-01-01 00:00:00.000000001', 9, 'UTC'),
    t <= toDateTime64('1969-12-31 23:59:59.999999999', 9, 'UTC')
FROM (SELECT toDateTime(arrayJoin([0, 4294967295]), 'UTC') AS t);
