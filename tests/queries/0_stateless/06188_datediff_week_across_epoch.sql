-- Week numbers before 1969-12-29 were rounded towards zero, so the week before the epoch week got the same number
-- and `dateDiff('week', ...)` and `age('week', ...)` counted one week too few across that Monday.
SET session_timezone = 'UTC';

SELECT dateDiff('week', toDate32('1969-12-28'), toDate32('1969-12-29'));
SELECT dateDiff('week', toDate32('1969-12-01'), toDate32('1970-02-01'));
SELECT age('week', toDate32('1969-12-28'), toDate32('1970-01-05'));
SELECT dateDiff('week', toDateTime64('1969-12-28 00:00:00', 3), toDateTime64('1969-12-29 00:00:00', 3));
SELECT age('week', toDateTime64('1969-12-28 00:00:00', 3), toDateTime64('1970-01-05 00:00:00', 3));

-- From one day to the next, the week changes exactly when the next day is a Monday.
SELECT countIf(dateDiff('week', d - 1, d) != (toDayOfWeek(d) = 1))
FROM (SELECT toDate32('1968-01-01') + number AS d FROM numbers(1096));

SELECT countIf(dateDiff('week', t - 86400, t) != (toDayOfWeek(t) = 1))
FROM (SELECT toDateTime64('1968-01-01 12:00:00', 3) + toIntervalDay(number) AS t FROM numbers(1096));

SELECT toRelativeWeekNum(toDate32('1969-12-28')), toRelativeWeekNum(toDate32('1969-12-29'))
SETTINGS enable_extended_results_for_datetime_functions = 1;
