-- https://github.com/ClickHouse/ClickHouse/issues/112306
-- `dateDiff` and `age` calculated the start of an hour from the UTC offset of 1970. `Asia/Singapore` had +07:30 then, but it has had +08:00
-- since 1982, so its hours were treated as starting at :30, and half of the results were wrong by one hour. The offset was also subtracted instead of
-- being added, which matters if it has a quarter of an hour, as in `Australia/Eucla` (+08:45).

SELECT 'inside an hour, across the start of an hour, 30 and 90 minutes';
WITH 'Asia/Singapore' AS tz SELECT tz, dateDiff('hour', toDateTime('2025-01-15 10:10:00', tz), toDateTime('2025-01-15 10:40:00', tz)), dateDiff('hour', toDateTime('2025-01-15 10:50:00', tz), toDateTime('2025-01-15 11:10:00', tz)), age('hour', toDateTime('2025-01-15 10:10:00', tz), toDateTime('2025-01-15 10:40:00', tz)), age('hour', toDateTime('2025-01-15 10:50:00', tz), toDateTime('2025-01-15 12:20:00', tz));
WITH 'Asia/Kuala_Lumpur' AS tz SELECT tz, dateDiff('hour', toDateTime('2025-01-15 10:10:00', tz), toDateTime('2025-01-15 10:40:00', tz)), dateDiff('hour', toDateTime('2025-01-15 10:50:00', tz), toDateTime('2025-01-15 11:10:00', tz)), age('hour', toDateTime('2025-01-15 10:10:00', tz), toDateTime('2025-01-15 10:40:00', tz)), age('hour', toDateTime('2025-01-15 10:50:00', tz), toDateTime('2025-01-15 12:20:00', tz));
WITH 'Australia/Eucla' AS tz SELECT tz, dateDiff('hour', toDateTime('2025-01-15 10:10:00', tz), toDateTime('2025-01-15 10:40:00', tz)), dateDiff('hour', toDateTime('2025-01-15 10:50:00', tz), toDateTime('2025-01-15 11:10:00', tz)), age('hour', toDateTime('2025-01-15 10:10:00', tz), toDateTime('2025-01-15 10:40:00', tz)), age('hour', toDateTime('2025-01-15 10:50:00', tz), toDateTime('2025-01-15 12:20:00', tz));

SELECT 'dateDiff agrees with toStartOfHour, age is the elapsed time';
WITH 'Asia/Singapore' AS tz SELECT tz, countIf(dateDiff('hour', a, b) != intDiv(toStartOfHour(b) - toStartOfHour(a), 3600)), countIf(age('hour', a, b) != intDiv(b - a, 3600)) FROM (SELECT toDateTime('2025-01-15 00:00:00', tz) + number * 420 AS a, a + number * 7919 % 200000 AS b FROM numbers(1000));
WITH 'Asia/Kathmandu' AS tz SELECT tz, countIf(dateDiff('hour', a, b) != intDiv(toStartOfHour(b) - toStartOfHour(a), 3600)), countIf(age('hour', a, b) != intDiv(b - a, 3600)) FROM (SELECT toDateTime('2025-01-15 00:00:00', tz) + number * 420 AS a, a + number * 7919 % 200000 AS b FROM numbers(1000));
WITH 'Australia/Eucla' AS tz SELECT tz, countIf(dateDiff('hour', a, b) != intDiv(toStartOfHour(b) - toStartOfHour(a), 3600)), countIf(age('hour', a, b) != intDiv(b - a, 3600)) FROM (SELECT toDateTime('2025-01-15 00:00:00', tz) + number * 420 AS a, a + number * 7919 % 200000 AS b FROM numbers(1000));
WITH 'Asia/Kolkata' AS tz SELECT tz, countIf(dateDiff('hour', a, b) != intDiv(toStartOfHour(b) - toStartOfHour(a), 3600)), countIf(age('hour', a, b) != intDiv(b - a, 3600)) FROM (SELECT toDateTime('2025-01-15 00:00:00', tz) + number * 420 AS a, a + number * 7919 % 200000 AS b FROM numbers(1000));
WITH 'Europe/Berlin' AS tz SELECT tz, countIf(dateDiff('hour', a, b) != intDiv(toStartOfHour(b) - toStartOfHour(a), 3600)), countIf(age('hour', a, b) != intDiv(b - a, 3600)) FROM (SELECT toDateTime('2025-03-28 00:00:00', tz) + number * 420 AS a, a + number * 7919 % 200000 AS b FROM numbers(1000));

SELECT 'the clock is moved by a part of an hour: dateDiff is how many times toStartOfHour changes';
WITH 'Asia/Singapore' AS tz SELECT tz, dateDiff('hour', toDateTime('1981-12-31 23:00:00', tz), toDateTime('1982-01-01 00:30:00', tz));
WITH 'Asia/Singapore' AS tz, hours AS (SELECT toDateTime('1981-12-31 20:00:00', tz) + number * 600 AS t, dense_rank() OVER (ORDER BY toStartOfHour(t)) AS n FROM numbers(48)) SELECT tz, '+30', countIf(dateDiff('hour', a.t, b.t) != b.n - a.n), countIf(age('hour', a.t, b.t) != intDiv(b.t - a.t, 3600)) FROM hours AS a CROSS JOIN hours AS b;
WITH 'America/Guyana' AS tz, hours AS (SELECT toDateTime('1975-07-31 20:00:00', tz) + number * 600 AS t, dense_rank() OVER (ORDER BY toStartOfHour(t)) AS n FROM numbers(48)) SELECT tz, '+45', countIf(dateDiff('hour', a.t, b.t) != b.n - a.n), countIf(age('hour', a.t, b.t) != intDiv(b.t - a.t, 3600)) FROM hours AS a CROSS JOIN hours AS b;
WITH 'Asia/Pyongyang' AS tz, hours AS (SELECT toDateTime('2015-08-14 20:00:00', tz) + number * 600 AS t, dense_rank() OVER (ORDER BY toStartOfHour(t)) AS n FROM numbers(48)) SELECT tz, '-30', countIf(dateDiff('hour', a.t, b.t) != b.n - a.n), countIf(age('hour', a.t, b.t) != intDiv(b.t - a.t, 3600)) FROM hours AS a CROSS JOIN hours AS b;
WITH 'Australia/Lord_Howe' AS tz, hours AS (SELECT toDateTime('2025-04-05 20:00:00', tz) + number * 600 AS t, dense_rank() OVER (ORDER BY toStartOfHour(t)) AS n FROM numbers(60)) SELECT tz, '-30', countIf(dateDiff('hour', a.t, b.t) != b.n - a.n), countIf(age('hour', a.t, b.t) != intDiv(b.t - a.t, 3600)) FROM hours AS a CROSS JOIN hours AS b;
WITH 'Australia/Lord_Howe' AS tz, hours AS (SELECT toDateTime('2025-10-04 20:00:00', tz) + number * 600 AS t, dense_rank() OVER (ORDER BY toStartOfHour(t)) AS n FROM numbers(60)) SELECT tz, '+30', countIf(dateDiff('hour', a.t, b.t) != b.n - a.n), countIf(age('hour', a.t, b.t) != intDiv(b.t - a.t, 3600)) FROM hours AS a CROSS JOIN hours AS b;

SELECT 'the other direction, DateTime64, Date';
WITH 'Asia/Singapore' AS tz SELECT dateDiff('hour', toDateTime('2025-01-15 11:10:00', tz), toDateTime('2025-01-15 10:50:00', tz)), age('hour', toDateTime('2025-01-15 12:20:00', tz), toDateTime('2025-01-15 10:50:00', tz));
WITH 'Asia/Singapore' AS tz SELECT age('hour', toDateTime64('2025-01-15 10:00:00.001', 3, tz), toDateTime64('2025-01-15 11:00:00.000000', 6, tz)), age('hour', toDateTime64('2025-01-15 10:00:00.001', 3, tz), toDateTime64('2025-01-15 11:00:00.001000', 6, tz));
WITH 'Asia/Singapore' AS tz SELECT dateDiff('hour', toDate('2025-01-15'), toDateTime('2025-01-15 10:40:00', tz), tz), age('hour', toDate32('2025-01-15'), toDateTime('2025-01-15 10:40:00', tz), tz);

SELECT 'before 1970 the offset of that time is used too: +02:30:17 in Moscow, +05:21:10 and +05:30 in Kolkata';
WITH 'Europe/Moscow' AS tz SELECT dateDiff('hour', toDateTime64('1905-01-15 10:10:00', 0, tz), toDateTime64('1905-01-15 10:50:00', 0, tz)), dateDiff('hour', toDateTime64('1905-01-15 10:50:00', 0, tz), toDateTime64('1905-01-15 11:10:00', 0, tz));
WITH 'Asia/Kolkata' AS tz SELECT dateDiff('hour', toDateTime64('1905-01-15 10:10:00', 0, tz), toDateTime64('1905-01-15 10:50:00', 0, tz)), dateDiff('hour', toDateTime64('1905-01-01 00:00:00', 0, tz), toDateTime64('1975-01-01 00:00:00', 0, tz)) = 24 * dateDiff('day', toDate32('1905-01-01'), toDate32('1975-01-01'));

SELECT 'different time zones: 10 hours elapse';
SELECT dateDiff('hour', toDateTime('2025-01-15 00:00:00', 'UTC'), toDateTime('2025-01-15 18:00:00', 'Asia/Shanghai')), age('hour', toDateTime('2025-01-15 00:00:00', 'UTC'), toDateTime('2025-01-15 18:00:00', 'Asia/Shanghai'));
