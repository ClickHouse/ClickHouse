-- An explicit origin anchors fixed-length intervals by elapsed time, even across DST or odd offsets.
-- MONTH/QUARTER/YEAR remain calendar-based.

SELECT 'New York: skipped hour and bucket origin';
WITH
    toDateTime('2026-03-08 00:00:00', 'America/New_York') AS origin,
    addHours(origin, 3) AS t
SELECT
    toStartOfInterval(origin, INTERVAL 1 DAY, origin, 'America/New_York') = origin,
    toStartOfInterval(t, INTERVAL 1 DAY, origin, 'America/New_York') = origin,
    toStartOfInterval(origin, INTERVAL 1 WEEK, origin, 'America/New_York') = origin,
    toStartOfInterval(t, INTERVAL 1 WEEK, origin, 'America/New_York') = origin;

SELECT 'Berlin: spring-forward day';
WITH
    toDateTime('2026-03-29 00:00:00', 'Europe/Berlin') AS origin,
    addHours(origin, 3) AS t
SELECT
    toStartOfInterval(t, INTERVAL 1 DAY, origin, 'Europe/Berlin') = origin,
    toStartOfInterval(t, INTERVAL 1 WEEK, origin, 'Europe/Berlin') = origin;

SELECT 'New York: repeated hour';
WITH
    toDateTime('2026-11-01 00:30:00', 'America/New_York') AS origin,
    addHours(origin, 26) AS t
SELECT
    toStartOfInterval(t, INTERVAL 1 DAY, origin, 'America/New_York') = addHours(origin, 24),
    toStartOfInterval(t, INTERVAL 1 WEEK, origin, 'America/New_York') = origin;

SELECT 'DateTime64: fractional origin around DST';
WITH
    toDateTime64('2026-03-08 00:00:00.123', 3, 'America/New_York') AS origin
SELECT
    toStartOfInterval(addSeconds(origin, 86401), INTERVAL 1 DAY, origin, 'America/New_York') = addSeconds(origin, 86400),
    toStartOfInterval(addSeconds(origin, 86401), INTERVAL 1 WEEK, origin, 'America/New_York') = origin,
    toStartOfInterval(addSeconds(origin, 61), INTERVAL 1 MINUTE, origin, 'America/New_York') = addSeconds(origin, 60);

SELECT 'Multi-hour intervals span civil midnights';
WITH
    toDateTime('2026-03-08 00:00:00', 'America/New_York') AS origin
SELECT
    toStartOfInterval(addHours(origin, 27), INTERVAL 5 HOUR, origin, 'America/New_York') = addHours(origin, 25),
    toStartOfInterval(addHours(origin, 24), INTERVAL 5 HOUR, origin, 'America/New_York') = addHours(origin, 20),
    toStartOfInterval(addHours(origin, 27), INTERVAL 7 HOUR, origin, 'America/New_York') = addHours(origin, 21);

SELECT 'Monrovia: old sub-minute offset';
WITH toDateTime64('1970-06-17 07:39:21', 0, 'Africa/Monrovia') AS origin
SELECT
    toStartOfInterval(addSeconds(origin, 61), INTERVAL 1 MINUTE, origin, 'Africa/Monrovia') = addSeconds(origin, 60),
    toStartOfInterval(addSeconds(origin, 61), INTERVAL 60 SECOND, origin, 'Africa/Monrovia') = addSeconds(origin, 60),
    toStartOfInterval(addSeconds(origin, 3610), INTERVAL 1 HOUR, origin, 'Africa/Monrovia') = addSeconds(origin, 3600);

SELECT 'Date: calendar types with origin';
WITH
    toDate('2026-03-08') AS origin,
    toDate('2026-03-16') AS t
SELECT
    toStartOfInterval(t, INTERVAL 2 DAY, origin) = origin + 8,
    toStartOfInterval(t, INTERVAL 1 WEEK, origin) = origin + 7;

SELECT 'Date32: pre-epoch origin';
WITH
    toDate32('1969-12-30') AS origin,
    toDate32('1970-01-08') AS t
SELECT
    toStartOfInterval(t, INTERVAL 2 DAY, origin) = origin + 8,
    toStartOfInterval(t, INTERVAL 1 WEEK, origin) = origin + 7;

SELECT 'Huge interval length does not overflow';
WITH
    toDateTime64('2026-01-01 00:00:00.123', 3, 'UTC') AS origin,
    addDays(origin, 10) AS t
SELECT
    toStartOfInterval(t, toIntervalDay(1000000000000000), origin, 'UTC') = origin,
    toStartOfInterval(t, toIntervalWeek(1000000000000000), origin, 'UTC') = origin;

SELECT 'Nanosecond-origin precision';
WITH
    toDateTime64('2026-01-01 00:00:00.123456789', 9, 'UTC') AS origin,
    addSeconds(origin, 61) AS t
SELECT
    toStartOfInterval(t, INTERVAL 1 MINUTE, origin, 'UTC') = addSeconds(origin, 60),
    toStartOfInterval(t, INTERVAL 1 DAY, origin, 'UTC') = origin;

SELECT 'Calendar month origin behavior unchanged';
WITH
    toDateTime('2021-02-28 03:30:00', 'Europe/Amsterdam') AS origin,
    toDateTime('2021-03-28 03:45:00', 'Europe/Amsterdam') AS t
SELECT toStartOfInterval(t, INTERVAL 1 MONTH, origin, 'Europe/Amsterdam')
    = toDateTime('2021-03-28 03:30:00', 'Europe/Amsterdam');
