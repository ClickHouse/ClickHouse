-- Random settings limits: optimize_use_projections=(1, 1)
-- A function of time is computed from a key of an aggregate projection that is the time rounded to a shorter unit:
-- the projection is keyed by the minute, and the query groups by the hour, by the day or by the month.
-- Every query names the projection it has to read, and the results are the same as without projections.

-- With parallel replicas, a query cannot name the projection it has to read.
SET enable_parallel_replicas = 0;

DROP TABLE IF EXISTS tab;


SELECT 'The key is toStartOfMinute(t) in UTC';
CREATE TABLE tab (t DateTime('UTC'), x UInt64, PROJECTION p (SELECT toStartOfMinute(t), count(), sum(x) GROUP BY toStartOfMinute(t))) ENGINE = MergeTree ORDER BY x;
INSERT INTO tab VALUES ('2024-02-29 23:59:59', 1), ('2024-03-01 00:00:00', 2), ('2024-03-01 00:00:59', 4), ('2024-03-01 00:01:00', 8), ('2024-03-01 00:14:59', 16), ('2024-03-01 00:15:00', 32), ('2024-03-01 00:59:59', 64), ('2024-03-01 01:00:00', 128), ('2024-03-01 11:59:59', 256), ('2024-03-01 12:00:00', 512), ('2024-03-31 23:59:59', 1024), ('2024-04-01 00:00:00', 2048);

-- Functions of a part of a day.
SELECT 'toStartOfFiveMinutes(t)', groupArray((k, c, s)) FROM (SELECT toStartOfFiveMinutes(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toStartOfFifteenMinutes(t)', groupArray((k, c, s)) FROM (SELECT toStartOfFifteenMinutes(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'timeSlot(t)', groupArray((k, c, s)) FROM (SELECT timeSlot(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toStartOfHour(t)', groupArray((k, c, s)) FROM (SELECT toStartOfHour(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toStartOfHour(t, \'UTC\')', groupArray((k, c, s)) FROM (SELECT toStartOfHour(t, 'UTC') AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toStartOfInterval(t, INTERVAL 15 MINUTE)', groupArray((k, c, s)) FROM (SELECT toStartOfInterval(t, INTERVAL 15 MINUTE) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toStartOfInterval(t, INTERVAL 7 MINUTE)', groupArray((k, c, s)) FROM (SELECT toStartOfInterval(t, INTERVAL 7 MINUTE) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toStartOfInterval(t, INTERVAL 3600 SECOND)', groupArray((k, c, s)) FROM (SELECT toStartOfInterval(t, INTERVAL 3600 SECOND) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toStartOfInterval(t, INTERVAL 6 HOUR)', groupArray((k, c, s)) FROM (SELECT toStartOfInterval(t, INTERVAL 6 HOUR) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'dateTrunc(\'hour\', t)', groupArray((k, c, s)) FROM (SELECT dateTrunc('hour', t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toHour(t)', groupArray((k, c, s)) FROM (SELECT toHour(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toMinute(t)', groupArray((k, c, s)) FROM (SELECT toMinute(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';

-- Functions of a day.
SELECT 'toDate(t)', groupArray((k, c, s)) FROM (SELECT toDate(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'CAST(t AS Date)', groupArray((k, c, s)) FROM (SELECT CAST(t AS Date) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toStartOfDay(t)', groupArray((k, c, s)) FROM (SELECT toStartOfDay(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toMonday(t)', groupArray((k, c, s)) FROM (SELECT toMonday(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toStartOfMonth(t)', groupArray((k, c, s)) FROM (SELECT toStartOfMonth(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toYYYYMM(t)', groupArray((k, c, s)) FROM (SELECT toYYYYMM(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toYear(t)', groupArray((k, c, s)) FROM (SELECT toYear(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toDayOfWeek(t)', groupArray((k, c, s)) FROM (SELECT toDayOfWeek(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toStartOfInterval(t, INTERVAL 1 DAY)', groupArray((k, c, s)) FROM (SELECT toStartOfInterval(t, INTERVAL 1 DAY) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'dateTrunc(\'month\', t)', groupArray((k, c, s)) FROM (SELECT dateTrunc('month', t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';

SELECT 'Several keys', groupArray((k1, k2, c, s)) FROM (SELECT toDate(t) AS k1, toHour(t) AS k2, count() AS c, sum(x) AS s FROM tab GROUP BY k1, k2 ORDER BY k1, k2) SETTINGS force_optimize_projection_name = 'p';
SELECT 'With the key itself', groupArray((k1, k2, c, s)) FROM (SELECT toStartOfMinute(t) AS k1, toStartOfHour(t) AS k2, count() AS c, sum(x) AS s FROM tab GROUP BY k1, k2 ORDER BY k1, k2) SETTINGS force_optimize_projection_name = 'p';
SELECT 'An expression of the hour', groupArray((k, c, s)) FROM (SELECT formatDateTime(toStartOfHour(t), '%F %H') || 'h' AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'A filter', count(), sum(x) FROM tab WHERE toStartOfHour(t) = '2024-03-01 00:00:00' AND toMinute(t) < 15 SETTINGS force_optimize_projection_name = 'p';
SELECT 'A filter and a key', groupArray((k, c, s)) FROM (SELECT toStartOfHour(t) AS k, count() AS c, sum(x) AS s FROM tab WHERE toHour(t) < 12 AND toDate(t) = '2024-03-01' GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';

-- A comparison with a moment that starts a minute.
SELECT 't >= \'2024-03-01 00:01:00\' AND t < \'2024-03-01 12:00:00\'', count(), sum(x) FROM tab WHERE t >= '2024-03-01 00:01:00' AND t < '2024-03-01 12:00:00' SETTINGS force_optimize_projection_name = 'p';
SELECT 't > \'2024-03-01 00:00:59\' AND t <= \'2024-03-01 11:59:59\'', count(), sum(x) FROM tab WHERE t > '2024-03-01 00:00:59' AND t <= '2024-03-01 11:59:59' SETTINGS force_optimize_projection_name = 'p';
SELECT 't BETWEEN \'2024-03-01 00:15:00\' AND \'2024-03-31 23:59:59\'', count(), sum(x) FROM tab WHERE t BETWEEN '2024-03-01 00:15:00' AND '2024-03-31 23:59:59' SETTINGS force_optimize_projection_name = 'p';

-- What a minute does not tell: the second, and a part that is not a whole number of minutes.
SELECT toSecond(t) AS k, count() FROM tab GROUP BY k SETTINGS force_optimize_projection_name = 'p'; -- { serverError INCORRECT_DATA }
SELECT toStartOfInterval(t, INTERVAL 90 SECOND) AS k, count() FROM tab GROUP BY k SETTINGS force_optimize_projection_name = 'p'; -- { serverError INCORRECT_DATA }
SELECT count() FROM tab WHERE t >= '2024-03-01 00:01:30' SETTINGS force_optimize_projection_name = 'p'; -- { serverError INCORRECT_DATA }

-- The setting, also under its former name.
SELECT toStartOfHour(t) AS k, count() FROM tab GROUP BY k SETTINGS force_optimize_projection_name = 'p', optimize_use_projection_time_keys = 0; -- { serverError INCORRECT_DATA }
SELECT toStartOfHour(t) AS k, count() FROM tab GROUP BY k SETTINGS force_optimize_projection_name = 'p', optimize_use_projection_day_keys = 0; -- { serverError INCORRECT_DATA }

DROP TABLE tab;

SELECT 'The key is toStartOfHour(t) in UTC';
CREATE TABLE tab (t DateTime('UTC'), x UInt64, PROJECTION p (SELECT toStartOfHour(t), count(), sum(x) GROUP BY toStartOfHour(t))) ENGINE = MergeTree ORDER BY x;
INSERT INTO tab VALUES ('2024-02-29 23:59:59', 1), ('2024-03-01 00:00:00', 2), ('2024-03-01 00:00:59', 4), ('2024-03-01 00:01:00', 8), ('2024-03-01 00:14:59', 16), ('2024-03-01 00:15:00', 32), ('2024-03-01 00:59:59', 64), ('2024-03-01 01:00:00', 128), ('2024-03-01 11:59:59', 256), ('2024-03-01 12:00:00', 512), ('2024-03-31 23:59:59', 1024), ('2024-04-01 00:00:00', 2048);
SELECT 'toStartOfInterval(t, INTERVAL 2 HOUR)', groupArray((k, c, s)) FROM (SELECT toStartOfInterval(t, INTERVAL 2 HOUR) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toStartOfInterval(t, INTERVAL 7 HOUR)', groupArray((k, c, s)) FROM (SELECT toStartOfInterval(t, INTERVAL 7 HOUR) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toHour(t)', groupArray((k, c, s)) FROM (SELECT toHour(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toDate(t)', groupArray((k, c, s)) FROM (SELECT toDate(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toStartOfMonth(t)', groupArray((k, c, s)) FROM (SELECT toStartOfMonth(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 't >= \'2024-03-01 01:00:00\' AND t < \'2024-03-01 12:00:00\'', count(), sum(x) FROM tab WHERE t >= '2024-03-01 01:00:00' AND t < '2024-03-01 12:00:00' SETTINGS force_optimize_projection_name = 'p';

-- An hour does not tell a part of it.
SELECT toStartOfFifteenMinutes(t) AS k, count() FROM tab GROUP BY k SETTINGS force_optimize_projection_name = 'p'; -- { serverError INCORRECT_DATA }
SELECT toMinute(t) AS k, count() FROM tab GROUP BY k SETTINGS force_optimize_projection_name = 'p'; -- { serverError INCORRECT_DATA }
SELECT toStartOfInterval(t, INTERVAL 90 MINUTE) AS k, count() FROM tab GROUP BY k SETTINGS force_optimize_projection_name = 'p'; -- { serverError INCORRECT_DATA }
SELECT count() FROM tab WHERE t >= '2024-03-01 00:15:00' SETTINGS force_optimize_projection_name = 'p'; -- { serverError INCORRECT_DATA }

DROP TABLE tab;

SELECT 'The key is toStartOfInterval(t, INTERVAL 5 MINUTE) in UTC';
CREATE TABLE tab (t DateTime('UTC'), x UInt64, PROJECTION p (SELECT toStartOfInterval(t, INTERVAL 5 MINUTE), count(), sum(x) GROUP BY toStartOfInterval(t, INTERVAL 5 MINUTE))) ENGINE = MergeTree ORDER BY x;
INSERT INTO tab VALUES ('2024-02-29 23:59:59', 1), ('2024-03-01 00:00:00', 2), ('2024-03-01 00:00:59', 4), ('2024-03-01 00:01:00', 8), ('2024-03-01 00:14:59', 16), ('2024-03-01 00:15:00', 32), ('2024-03-01 00:59:59', 64), ('2024-03-01 01:00:00', 128), ('2024-03-01 11:59:59', 256), ('2024-03-01 12:00:00', 512), ('2024-03-31 23:59:59', 1024), ('2024-04-01 00:00:00', 2048);
SELECT 'toStartOfFifteenMinutes(t)', groupArray((k, c, s)) FROM (SELECT toStartOfFifteenMinutes(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toStartOfHour(t)', groupArray((k, c, s)) FROM (SELECT toStartOfHour(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toHour(t)', groupArray((k, c, s)) FROM (SELECT toHour(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toDate(t)', groupArray((k, c, s)) FROM (SELECT toDate(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';

-- Seven minutes are not a whole number of the parts of five minutes.
SELECT toStartOfInterval(t, INTERVAL 7 MINUTE) AS k, count() FROM tab GROUP BY k SETTINGS force_optimize_projection_name = 'p'; -- { serverError INCORRECT_DATA }
SELECT toStartOfMinute(t) AS k, count() FROM tab GROUP BY k SETTINGS force_optimize_projection_name = 'p'; -- { serverError INCORRECT_DATA }

DROP TABLE tab;

SELECT 'The key is toStartOfInterval(t, INTERVAL 7 MINUTE) in UTC';
CREATE TABLE tab (t DateTime('UTC'), x UInt64, PROJECTION p (SELECT toStartOfInterval(t, INTERVAL 7 MINUTE), count(), sum(x) GROUP BY toStartOfInterval(t, INTERVAL 7 MINUTE))) ENGINE = MergeTree ORDER BY x;
INSERT INTO tab VALUES ('2024-02-29 23:59:59', 1), ('2024-03-01 00:00:00', 2), ('2024-03-01 00:00:59', 4), ('2024-03-01 00:01:00', 8), ('2024-03-01 00:14:59', 16), ('2024-03-01 00:15:00', 32), ('2024-03-01 00:59:59', 64), ('2024-03-01 01:00:00', 128), ('2024-03-01 11:59:59', 256), ('2024-03-01 12:00:00', 512), ('2024-03-31 23:59:59', 1024), ('2024-04-01 00:00:00', 2048);
-- Its parts are counted from 1970-01-01 00:00:00, and a midnight is inside a part.
SELECT 'toStartOfInterval(t, INTERVAL 14 MINUTE)', groupArray((k, c, s)) FROM (SELECT toStartOfInterval(t, INTERVAL 14 MINUTE) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT toDate(t) AS k, count() FROM tab GROUP BY k SETTINGS force_optimize_projection_name = 'p'; -- { serverError INCORRECT_DATA }
SELECT toStartOfHour(t) AS k, count() FROM tab GROUP BY k SETTINGS force_optimize_projection_name = 'p'; -- { serverError INCORRECT_DATA }

DROP TABLE tab;
