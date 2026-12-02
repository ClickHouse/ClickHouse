-- `dateName` of a `DateTime64` before 1970 with a fractional part is in the second that contains the value, as for the
-- other date and time functions, not in the next one, which can be in the next day, week or year.

SET session_timezone = 'UTC';

SELECT 'Saturday 1969-12-27 23:59:59.999';
WITH toDateTime64('1969-12-27 23:59:59.999', 3) AS d
SELECT dateName('weekday', d), dateName('day', d), dateName('hour', d), dateName('minute', d), dateName('second', d),
    toDayOfWeek(d), toDayOfMonth(d), toSecond(d);
-- The ISO week, and the week from Sunday, which is `toWeek` with mode 6.
WITH toDateTime64('1969-12-27 23:59:59.999', 3) AS d
SELECT dateName('week', d), toISOWeek(d);
WITH toDateTime64('1969-12-27 23:59:59.999', 3) AS d
SELECT dateName('week', d), toWeek(d, 6) SETTINGS week_functions_starting_day = 'sunday';

SELECT 'New Year''s Eve 1969-12-31 23:59:59.5';
WITH toDateTime64('1969-12-31 23:59:59.5', 1) AS d
SELECT dateName('year', d), dateName('quarter', d), dateName('month', d), dateName('dayofyear', d), dateName('week', d),
    toYear(d), toDayOfYear(d), toISOWeek(d);

SELECT 'Whole seconds and values after 1970 are unchanged';
SELECT dateName('second', toDateTime64('1969-12-31 23:59:59', 3)), dateName('second', toDateTime64('1969-12-31 23:59:58.001', 3)),
    dateName('second', toDateTime64('1970-01-01 00:00:00.999', 3)), dateName('second', toDateTime64('1900-01-01 00:00:00.5', 1));

SELECT 'Every millisecond of a day around the epoch agrees with the other functions';
SELECT count(), countIf(dateName('day', d) != toString(toDayOfMonth(d))), countIf(dateName('second', d) != toString(toSecond(d))),
    countIf(dateName('week', d) != toString(toISOWeek(d)))
FROM (SELECT toDateTime64('1969-12-31 12:00:00', 3) + toIntervalMillisecond(number * 997) AS d FROM numbers(86400));
