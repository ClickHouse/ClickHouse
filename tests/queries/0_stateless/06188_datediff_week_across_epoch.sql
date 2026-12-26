-- Week numbers from 1900 to 1969-12-28 were rounded towards zero, one more than the floor used outside the lookup table
-- before 1900. So `dateDiff('week', ...)` and `age('week', ...)` counted one week too few across 1969-12-29 and one too
-- many across the start of the lookup table in 1900.
SET session_timezone = 'UTC';

SELECT dateDiff('week', toDate32('1969-12-28'), toDate32('1969-12-29'));
SELECT dateDiff('week', toDate32('1969-12-01'), toDate32('1970-02-01'));
SELECT age('week', toDate32('1969-12-28'), toDate32('1970-01-05'));
SELECT dateDiff('week', toDateTime64('1969-12-28 00:00:00', 3), toDateTime64('1969-12-29 00:00:00', 3));
SELECT age('week', toDateTime64('1969-12-28 00:00:00', 3), toDateTime64('1970-01-05 00:00:00', 3));
SELECT dateDiff('week', toDate32('1899-12-31'), toDate32('1900-01-01'));

-- From one day to the next, the week changes exactly when the next day is a Monday.
SELECT countIf(dateDiff('week', d - 1, d) != (toDayOfWeek(d) = 1))
FROM (SELECT toDate32('1968-01-01') + number AS d FROM numbers(1096));

SELECT countIf(dateDiff('week', t - 86400, t) != (toDayOfWeek(t) = 1))
FROM (SELECT toDateTime64('1968-01-01 12:00:00', 3) + toIntervalDay(number) AS t FROM numbers(1096));

SELECT countIf(dateDiff('week', d - 1, d) != (toDayOfWeek(d) = 1))
FROM (SELECT toDate32('1899-01-01') + number AS d FROM numbers(730));

SELECT countIf(dateDiff('week', t - 86400, t) != (toDayOfWeek(t) = 1))
FROM (SELECT toDateTime64('1899-01-01 12:00:00', 3) + toIntervalDay(number) AS t FROM numbers(730));
