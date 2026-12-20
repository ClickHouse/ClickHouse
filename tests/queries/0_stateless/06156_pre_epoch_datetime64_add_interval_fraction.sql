-- A calendar step (days in a time zone with offset changes, months, quarters, years) on a `DateTime64` before the epoch
-- with a fractional part applies to the second the value is in, not to the next one, also in `WITH FILL`.
-- https://github.com/ClickHouse/ClickHouse/issues/140677

SELECT '-- addMonths and the like';
SELECT addMonths(toDateTime64('1969-02-28 23:59:59.500', 3, 'UTC'), 1), toDateTime64('1969-02-28 23:59:59.500', 3, 'UTC') + INTERVAL 1 MONTH, date_add(MONTH, 1, toDateTime64('1969-02-28 23:59:59.500', 3, 'UTC'));
SELECT addQuarters(toDateTime64('1969-02-28 23:59:59.500', 3, 'UTC'), 1);
SELECT subtractMonths(toDateTime64('1969-02-28 23:59:59.500', 3, 'UTC'), 1);
SELECT addMonths(toDateTime64('1969-01-30 23:59:59.500', 3, 'UTC'), 1);
SELECT addYears(toDateTime64('1967-02-28 23:59:59.500', 3, 'UTC'), 1);
SELECT addYears(toDateTime64('1969-02-28 23:59:59.123456789', 9, 'UTC'), -1);
SELECT addMonths(toDateTime64('1969-02-28 23:59:59.500', 3, 'UTC') + toIntervalMillisecond(number * 250), 1) FROM numbers(4);

SELECT '-- a time zone that changes its offset right after the value';
SELECT addDays(toDateTime64('1969-04-27 01:59:59.500', 3, 'America/New_York'), 1);
SELECT addWeeks(toDateTime64('1969-04-27 01:59:59.500', 3, 'America/New_York'), 1);
SELECT addMonths(toDateTime64('1969-04-27 01:59:59.500', 3, 'America/New_York'), 1);

SELECT '-- unchanged';
SELECT addMonths(toDateTime64('1970-02-28 23:59:59.500', 3, 'UTC'), 1);
SELECT addMonths(toDateTime64('1969-02-28 23:59:59.000', 3, 'UTC'), 1);

SELECT '-- WITH FILL';
SELECT ts
FROM VALUES('ts DateTime64(3, \'UTC\')', (toDateTime64('1969-02-28 23:59:59.500', 3, 'UTC')))
ORDER BY ts WITH FILL TO toDateTime64('1969-04-05 00:00:00.000', 3, 'UTC') STEP INTERVAL 1 MONTH;

SELECT ts
FROM VALUES('ts DateTime64(3, \'UTC\')', (toDateTime64('1969-04-28 23:59:59.500', 3, 'UTC')))
ORDER BY ts DESC WITH FILL TO toDateTime64('1969-01-01 00:00:00.000', 3, 'UTC') STEP INTERVAL -1 MONTH;

SELECT ts
FROM VALUES('ts DateTime64(3, \'UTC\')', (toDateTime64('1966-02-28 23:59:59.500', 3, 'UTC')))
ORDER BY ts WITH FILL TO toDateTime64('1969-01-01 00:00:00.000', 3, 'UTC') STEP INTERVAL 1 YEAR;

SELECT ts
FROM VALUES('ts DateTime64(3, \'America/New_York\')', (toDateTime64('1969-04-26 01:59:59.500', 3, 'America/New_York')))
ORDER BY ts WITH FILL TO toDateTime64('1969-04-29 03:00:00.000', 3, 'America/New_York') STEP INTERVAL 1 DAY;

SELECT count(), max(ts) FROM
(
    SELECT ts
    FROM VALUES('ts DateTime64(3, \'UTC\')', (toDateTime64('1969-01-30 23:59:59.500', 3, 'UTC')))
    ORDER BY ts WITH FILL STEP INTERVAL 1 DAY STALENESS INTERVAL 1 MONTH
);
