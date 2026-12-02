-- An INTERVAL offset of a RANGE frame bounds the frame by the ORDER BY value minus or plus the interval.
-- Every frame is compared with the same range computed directly from the values of the column.

CREATE TABLE dates (d Date, d32 Date32, nd Nullable(Date)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO dates SELECT toDate('2023-01-01') + number, toDate32('2023-01-01') + number, if(number % 50 = 0, NULL, toDate('2023-01-01') + number) FROM numbers(800);

-- Days and weeks on a Date column are the same as plain numbers of days.

SELECT 'Date, DAY and WEEK',
    min(days = days_as_number),
    min(weeks = weeks_as_number),
    min(function_form = days_as_number)
FROM
(
    SELECT
        count() OVER (ORDER BY d RANGE BETWEEN INTERVAL 2 DAY PRECEDING AND INTERVAL 3 DAY FOLLOWING) AS days,
        count() OVER (ORDER BY d RANGE BETWEEN 2 PRECEDING AND 3 FOLLOWING) AS days_as_number,
        count() OVER (ORDER BY d RANGE BETWEEN INTERVAL 2 WEEK PRECEDING AND CURRENT ROW) AS weeks,
        count() OVER (ORDER BY d RANGE BETWEEN 14 PRECEDING AND CURRENT ROW) AS weeks_as_number,
        count() OVER (ORDER BY d RANGE BETWEEN toIntervalDay(2) PRECEDING AND toIntervalDay(3) FOLLOWING) AS function_form
    FROM dates
);

-- Months, quarters and years follow the calendar, also at the ends of months and on a leap day.

SELECT 'Date, MONTH, QUARTER and YEAR',
    min(month_preceding = arrayCount(x -> x >= d - INTERVAL 1 MONTH AND x <= d, ds)),
    min(month_following = arrayCount(x -> x >= d AND x <= d + INTERVAL 1 MONTH, ds)),
    min(months_before_row = arrayCount(x -> x >= d - INTERVAL 3 MONTH AND x <= d - INTERVAL 1 MONTH, ds)),
    min(quarter_preceding = arrayCount(x -> x >= d - INTERVAL 1 QUARTER AND x <= d, ds)),
    min(year_and_month = arrayCount(x -> x >= d - INTERVAL 1 YEAR AND x <= d + INTERVAL 1 MONTH, ds)),
    min(month_preceding_desc = arrayCount(x -> x >= d AND x <= d + INTERVAL 1 MONTH, ds)),
    min(named_window = arrayCount(x -> x >= d - INTERVAL 1 MONTH AND x <= d, ds))
FROM
(
    SELECT
        d,
        (SELECT groupArray(d) FROM dates) AS ds,
        count() OVER (ORDER BY d RANGE BETWEEN INTERVAL 1 MONTH PRECEDING AND CURRENT ROW) AS month_preceding,
        count() OVER (ORDER BY d RANGE BETWEEN CURRENT ROW AND INTERVAL 1 MONTH FOLLOWING) AS month_following,
        count() OVER (ORDER BY d RANGE BETWEEN INTERVAL 3 MONTH PRECEDING AND INTERVAL 1 MONTH PRECEDING) AS months_before_row,
        count() OVER (ORDER BY d RANGE BETWEEN INTERVAL 1 QUARTER PRECEDING AND CURRENT ROW) AS quarter_preceding,
        count() OVER (ORDER BY d RANGE BETWEEN INTERVAL 1 YEAR PRECEDING AND INTERVAL 1 MONTH FOLLOWING) AS year_and_month,
        count() OVER (ORDER BY d DESC RANGE BETWEEN INTERVAL 1 MONTH PRECEDING AND CURRENT ROW) AS month_preceding_desc,
        count() OVER w AS named_window
    FROM dates
    WINDOW w AS (ORDER BY d RANGE BETWEEN INTERVAL 1 MONTH PRECEDING AND CURRENT ROW)
);

SELECT 'Date32, MONTH and YEAR',
    min(month_preceding = arrayCount(x -> x >= d32 - INTERVAL 1 MONTH AND x <= d32, ds)),
    min(year_following = arrayCount(x -> x >= d32 AND x <= d32 + INTERVAL 1 YEAR, ds))
FROM
(
    SELECT
        d32,
        (SELECT groupArray(d32) FROM dates) AS ds,
        count() OVER (ORDER BY d32 RANGE BETWEEN INTERVAL 1 MONTH PRECEDING AND CURRENT ROW) AS month_preceding,
        count() OVER (ORDER BY d32 RANGE BETWEEN CURRENT ROW AND INTERVAL 1 YEAR FOLLOWING) AS year_following
    FROM dates
);

-- The frame of a row with a NULL value is the rows with NULL; the other rows do not see them.

SELECT 'Nullable(Date)',
    min(month_preceding = if(is_null, nulls, arrayCount(x -> x >= value - INTERVAL 1 MONTH AND x <= value, ds))),
    min(month_preceding_nulls_first = if(is_null, nulls, arrayCount(x -> x >= value - INTERVAL 1 MONTH AND x <= value, ds)))
FROM
(
    SELECT
        nd IS NULL AS is_null,
        assumeNotNull(nd) AS value,
        (SELECT groupArray(assumeNotNull(nd)) FROM dates WHERE nd IS NOT NULL) AS ds,
        (SELECT count() FROM dates WHERE nd IS NULL) AS nulls,
        count() OVER (ORDER BY nd RANGE BETWEEN INTERVAL 1 MONTH PRECEDING AND CURRENT ROW) AS month_preceding,
        count() OVER (ORDER BY nd NULLS FIRST RANGE BETWEEN INTERVAL 1 MONTH PRECEDING AND CURRENT ROW) AS month_preceding_nulls_first
    FROM dates
);

-- A bound before the first or after the last date that the Date type can hold is beyond every row.

CREATE TABLE date_edges (d Date) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO date_edges SELECT toDate([0, 1, 2, 4, 65531, 65533, 65534, 65535][number + 1]) FROM numbers(8);

SELECT 'Date, both ends',
    min(preceding = arrayCount(x -> x BETWEEN w - 3 AND w, ws)),
    min(following = arrayCount(x -> x BETWEEN w AND w + 3, ws)),
    min(before_row = arrayCount(x -> x BETWEEN w - 3 AND w - 1, ws)),
    min(after_row = arrayCount(x -> x BETWEEN w + 1 AND w + 3, ws))
FROM
(
    SELECT
        toInt64(toUInt16(d)) AS w,
        (SELECT groupArray(toInt64(toUInt16(d))) FROM date_edges) AS ws,
        count() OVER (ORDER BY d RANGE BETWEEN INTERVAL 3 DAY PRECEDING AND CURRENT ROW) AS preceding,
        count() OVER (ORDER BY d RANGE BETWEEN CURRENT ROW AND INTERVAL 3 DAY FOLLOWING) AS following,
        count() OVER (ORDER BY d RANGE BETWEEN INTERVAL 3 DAY PRECEDING AND INTERVAL 1 DAY PRECEDING) AS before_row,
        count() OVER (ORDER BY d RANGE BETWEEN INTERVAL 1 DAY FOLLOWING AND INTERVAL 3 DAY FOLLOWING) AS after_row
    FROM date_edges
);

-- Seconds, minutes and hours on a DateTime column are plain numbers of seconds in any time zone;
-- days and weeks are, when the time zone has a fixed offset.

CREATE TABLE times (utc DateTime('UTC'), berlin DateTime('Europe/Berlin'), utc64 DateTime64(3, 'UTC')) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO times SELECT
    toDateTime(1729900000 + number * 1700, 'UTC'),
    toDateTime(1729900000 + number * 1700, 'Europe/Berlin'),
    toDateTime64(1729900000 + number * 0.3, 3, 'UTC')
FROM numbers(500);

SELECT 'DateTime, fixed length units',
    min(seconds = seconds_as_number),
    min(minutes = minutes_as_number),
    min(hours = hours_as_number),
    min(days = days_as_number),
    min(weeks = weeks_as_number),
    min(berlin_hours = hours_as_number)
FROM
(
    SELECT
        count() OVER (ORDER BY utc RANGE BETWEEN INTERVAL 5000 SECOND PRECEDING AND CURRENT ROW) AS seconds,
        count() OVER (ORDER BY utc RANGE BETWEEN 5000 PRECEDING AND CURRENT ROW) AS seconds_as_number,
        count() OVER (ORDER BY utc RANGE BETWEEN INTERVAL 90 MINUTE PRECEDING AND INTERVAL 30 MINUTE FOLLOWING) AS minutes,
        count() OVER (ORDER BY utc RANGE BETWEEN 5400 PRECEDING AND 1800 FOLLOWING) AS minutes_as_number,
        count() OVER (ORDER BY utc RANGE BETWEEN INTERVAL 25 HOUR PRECEDING AND CURRENT ROW) AS hours,
        count() OVER (ORDER BY utc RANGE BETWEEN 90000 PRECEDING AND CURRENT ROW) AS hours_as_number,
        count() OVER (ORDER BY utc RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND CURRENT ROW) AS days,
        count() OVER (ORDER BY utc RANGE BETWEEN 86400 PRECEDING AND CURRENT ROW) AS days_as_number,
        count() OVER (ORDER BY utc RANGE BETWEEN CURRENT ROW AND INTERVAL 1 WEEK FOLLOWING) AS weeks,
        count() OVER (ORDER BY utc RANGE BETWEEN CURRENT ROW AND 604800 FOLLOWING) AS weeks_as_number,
        count() OVER (ORDER BY berlin RANGE BETWEEN INTERVAL 25 HOUR PRECEDING AND CURRENT ROW) AS berlin_hours
    FROM times
);

SELECT 'DateTime64',
    min(milliseconds = arrayCount(x -> x BETWEEN w - 700 AND w, ws)),
    min(seconds = arrayCount(x -> x BETWEEN w AND w + 2000, ws))
FROM
(
    SELECT
        toUnixTimestamp64Milli(utc64) AS w,
        (SELECT groupArray(toUnixTimestamp64Milli(utc64)) FROM times) AS ws,
        count() OVER (ORDER BY utc64 RANGE BETWEEN INTERVAL 700 MILLISECOND PRECEDING AND CURRENT ROW) AS milliseconds,
        count() OVER (ORDER BY utc64 RANGE BETWEEN CURRENT ROW AND INTERVAL 2 SECOND FOLLOWING) AS seconds
    FROM times
);

-- A view keeps the interval, and a query sent to another server gives the same result.

CREATE VIEW dates_view AS SELECT d, count() OVER (ORDER BY d RANGE BETWEEN INTERVAL 1 MONTH PRECEDING AND CURRENT ROW) AS c FROM dates;

SELECT 'view',
    (SELECT sum(cityHash64(d, c)) FROM dates_view)
    =
    (SELECT sum(cityHash64(d, c)) FROM (SELECT d, count() OVER (ORDER BY d RANGE BETWEEN INTERVAL 1 MONTH PRECEDING AND CURRENT ROW) AS c FROM dates));

SELECT 'remote',
    (
        SELECT sum(cityHash64(d, c))
        FROM (SELECT d, count() OVER (ORDER BY d RANGE BETWEEN INTERVAL 1 MONTH PRECEDING AND INTERVAL 2 DAY FOLLOWING) AS c FROM remote('127.0.0.2', currentDatabase(), dates))
    )
    =
    (
        SELECT sum(cityHash64(d, c))
        FROM (SELECT d, count() OVER (ORDER BY d RANGE BETWEEN INTERVAL 1 MONTH PRECEDING AND INTERVAL 2 DAY FOLLOWING) AS c FROM dates)
    )
SETTINGS prefer_localhost_replica = 0;

SELECT 'remote, serialized plan',
    (
        SELECT sum(cityHash64(d, c))
        FROM (SELECT d, count() OVER (ORDER BY d RANGE BETWEEN INTERVAL 1 MONTH PRECEDING AND INTERVAL 2 DAY FOLLOWING) AS c FROM remote('127.0.0.2', currentDatabase(), dates))
    )
    =
    (
        SELECT sum(cityHash64(d, c))
        FROM (SELECT d, count() OVER (ORDER BY d RANGE BETWEEN INTERVAL 1 MONTH PRECEDING AND INTERVAL 2 DAY FOLLOWING) AS c FROM dates)
    )
SETTINGS serialize_query_plan = 1, prefer_localhost_replica = 0, enable_parallel_replicas = 0;

-- Months, quarters and years need a Date or Date32 column.
SELECT count() OVER (ORDER BY utc RANGE BETWEEN INTERVAL 1 MONTH PRECEDING AND CURRENT ROW) FROM times; -- { serverError BAD_ARGUMENTS }
SELECT count() OVER (ORDER BY utc64 RANGE BETWEEN INTERVAL 1 YEAR PRECEDING AND CURRENT ROW) FROM times; -- { serverError BAD_ARGUMENTS }

-- Days and weeks on a DateTime column need a time zone with a fixed offset.
SELECT count() OVER (ORDER BY berlin RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND CURRENT ROW) FROM times; -- { serverError BAD_ARGUMENTS }
SELECT count() OVER (ORDER BY berlin RANGE BETWEEN CURRENT ROW AND INTERVAL 1 WEEK FOLLOWING) FROM times; -- { serverError BAD_ARGUMENTS }

-- An interval must not be finer than the column.
SELECT count() OVER (ORDER BY d RANGE BETWEEN INTERVAL 1 HOUR PRECEDING AND CURRENT ROW) FROM dates; -- { serverError BAD_ARGUMENTS }
SELECT count() OVER (ORDER BY utc RANGE BETWEEN INTERVAL 1 MILLISECOND PRECEDING AND CURRENT ROW) FROM times; -- { serverError BAD_ARGUMENTS }
SELECT count() OVER (ORDER BY utc64 RANGE BETWEEN INTERVAL 1 MICROSECOND PRECEDING AND CURRENT ROW) FROM times; -- { serverError BAD_ARGUMENTS }

-- An interval must not be longer than the range of the type of the column.
SELECT count() OVER (ORDER BY d RANGE BETWEEN INTERVAL 65536 DAY PRECEDING AND CURRENT ROW) FROM dates; -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT count() OVER (ORDER BY d RANGE BETWEEN CURRENT ROW AND INTERVAL 200 YEAR FOLLOWING) FROM dates; -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT count() OVER (ORDER BY utc RANGE BETWEEN INTERVAL 49711 DAY PRECEDING AND CURRENT ROW) FROM times; -- { serverError ARGUMENT_OUT_OF_BOUND }

-- An interval needs a RANGE frame over a date or time column.
SELECT count() OVER (ORDER BY number RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND CURRENT ROW) FROM numbers(3); -- { serverError BAD_ARGUMENTS }
SELECT count() OVER (ORDER BY toString(d) RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND CURRENT ROW) FROM dates; -- { serverError BAD_ARGUMENTS }
SELECT count() OVER (ORDER BY d ROWS BETWEEN INTERVAL 1 DAY PRECEDING AND CURRENT ROW) FROM dates; -- { serverError BAD_ARGUMENTS }
SELECT count() OVER (ORDER BY d GROUPS BETWEEN INTERVAL 1 DAY PRECEDING AND CURRENT ROW) FROM dates; -- { serverError BAD_ARGUMENTS }

-- The frame start must not be after the frame end, and an interval must not be negative.
SELECT count() OVER (ORDER BY d RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND INTERVAL 2 DAY PRECEDING) FROM dates; -- { serverError BAD_ARGUMENTS }
SELECT count() OVER (ORDER BY d RANGE BETWEEN INTERVAL -1 DAY PRECEDING AND CURRENT ROW) FROM dates; -- { serverError BAD_ARGUMENTS }
