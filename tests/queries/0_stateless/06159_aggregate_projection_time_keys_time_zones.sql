-- Random settings limits: optimize_use_projections=(1, 1); index_granularity_bytes=(1048576, None)
-- Whether a key of an aggregate projection that is the time rounded to a part of a day computes a function of time depends
-- on the time zones: a part of the key must not contain a moment where the function changes its value, such as the midnight
-- of the time zone of the function, or the moment when the clock is moved.
-- Every query names the projection it has to read, and the results are the same as without projections.
-- A small random `index_granularity_bytes` makes the projection need more marks than the table, so it is not used.

-- With parallel replicas, a query cannot name the projection it has to read.
SET enable_parallel_replicas = 0;

DROP TABLE IF EXISTS tab;


SELECT 'The key is toStartOfHour(t) in Asia/Kolkata, 5:30 from UTC';
CREATE TABLE tab (t DateTime('Asia/Kolkata'), x UInt64, PROJECTION p (SELECT toStartOfHour(t), count(), sum(x) GROUP BY toStartOfHour(t))) ENGINE = MergeTree ORDER BY x;
INSERT INTO tab VALUES ('2024-02-29 23:59:59', 1), ('2024-03-01 00:00:00', 2), ('2024-03-01 00:29:59', 4), ('2024-03-01 00:30:00', 8), ('2024-03-01 00:59:59', 16), ('2024-03-01 01:00:00', 32), ('2024-03-01 05:29:59', 64), ('2024-03-01 05:30:00', 128), ('2024-03-31 23:59:59', 256), ('2024-04-01 00:00:00', 512);
SELECT 'toDate(t)', groupArray((k, c, s)) FROM (SELECT toDate(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toHour(t)', groupArray((k, c, s)) FROM (SELECT toHour(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toStartOfInterval(t, INTERVAL 3 HOUR)', groupArray((k, c, s)) FROM (SELECT toStartOfInterval(t, INTERVAL 3 HOUR) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toStartOfMonth(t)', groupArray((k, c, s)) FROM (SELECT toStartOfMonth(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 't >= \'2024-03-01 00:00:00\' AND t < \'2024-03-01 05:00:00\'', count(), sum(x) FROM tab WHERE t >= '2024-03-01 00:00:00' AND t < '2024-03-01 05:00:00' SETTINGS force_optimize_projection_name = 'p';

-- An hour of the clock of Asia/Kolkata starts at a half of an hour of UTC: the midnight of UTC is inside an hour,
-- and so is the start of a part of 3600 seconds, which are counted from 1970-01-01 00:00:00 UTC.
SELECT toDate(t, 'UTC') AS k, count() FROM tab GROUP BY k SETTINGS force_optimize_projection_name = 'p'; -- { serverError INCORRECT_DATA }
SELECT toHour(t, 'UTC') AS k, count() FROM tab GROUP BY k SETTINGS force_optimize_projection_name = 'p'; -- { serverError INCORRECT_DATA }
SELECT toStartOfInterval(t, INTERVAL 3600 SECOND) AS k, count() FROM tab GROUP BY k SETTINGS force_optimize_projection_name = 'p'; -- { serverError INCORRECT_DATA }

DROP TABLE tab;

SELECT 'The key is toStartOfInterval(t, INTERVAL 30 MINUTE) in Asia/Kolkata';
CREATE TABLE tab (t DateTime('Asia/Kolkata'), x UInt64, PROJECTION p (SELECT toStartOfInterval(t, INTERVAL 30 MINUTE), count(), sum(x) GROUP BY toStartOfInterval(t, INTERVAL 30 MINUTE))) ENGINE = MergeTree ORDER BY x;
INSERT INTO tab VALUES ('2024-02-29 23:59:59', 1), ('2024-03-01 00:00:00', 2), ('2024-03-01 00:29:59', 4), ('2024-03-01 00:30:00', 8), ('2024-03-01 00:59:59', 16), ('2024-03-01 01:00:00', 32), ('2024-03-01 05:29:59', 64), ('2024-03-01 05:30:00', 128), ('2024-03-31 23:59:59', 256), ('2024-04-01 00:00:00', 512);
SELECT 'toDate(t)', groupArray((k, c, s)) FROM (SELECT toDate(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toDate(t, \'UTC\')', groupArray((k, c, s)) FROM (SELECT toDate(t, 'UTC') AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toHour(t)', groupArray((k, c, s)) FROM (SELECT toHour(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toHour(t, \'UTC\')', groupArray((k, c, s)) FROM (SELECT toHour(t, 'UTC') AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toStartOfHour(t)', groupArray((k, c, s)) FROM (SELECT toStartOfHour(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toStartOfInterval(t, INTERVAL 3600 SECOND)', groupArray((k, c, s)) FROM (SELECT toStartOfInterval(t, INTERVAL 3600 SECOND) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';

DROP TABLE tab;

SELECT 'The key is toStartOfHour(t) in UTC, the functions are in other time zones';
CREATE TABLE tab (t DateTime('UTC'), x UInt64, PROJECTION p (SELECT toStartOfHour(t), count(), sum(x) GROUP BY toStartOfHour(t))) ENGINE = MergeTree ORDER BY x;
INSERT INTO tab VALUES ('2024-03-30 22:59:59', 1), ('2024-03-30 23:00:00', 2), ('2024-03-31 00:59:59', 4), ('2024-03-31 01:00:00', 8), ('2024-03-31 03:59:59', 16), ('2024-03-31 04:00:00', 32), ('2024-03-31 18:29:59', 64), ('2024-03-31 18:30:00', 128), ('2024-03-31 21:59:59', 256), ('2024-03-31 22:00:00', 512), ('2024-10-27 00:00:00', 1024), ('2024-10-27 00:59:59', 2048), ('2024-10-27 01:00:00', 4096), ('2024-10-27 01:59:59', 8192), ('2024-10-27 02:00:00', 16384);
SELECT 'toDate(t, \'Europe/Berlin\')', groupArray((k, c, s)) FROM (SELECT toDate(t, 'Europe/Berlin') AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toHour(t, \'Europe/Berlin\')', groupArray((k, c, s)) FROM (SELECT toHour(t, 'Europe/Berlin') AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toStartOfHour(t, \'America/New_York\')', groupArray((k, c, s)) FROM (SELECT toStartOfHour(t, 'America/New_York') AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toStartOfMonth(t, \'America/New_York\')', groupArray((k, c, s)) FROM (SELECT toStartOfMonth(t, 'America/New_York') AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';

-- A day of Asia/Kolkata and an hour of its clock start at a half of an hour of UTC.
SELECT toDate(t, 'Asia/Kolkata') AS k, count() FROM tab GROUP BY k SETTINGS force_optimize_projection_name = 'p'; -- { serverError INCORRECT_DATA }
SELECT toHour(t, 'Asia/Kolkata') AS k, count() FROM tab GROUP BY k SETTINGS force_optimize_projection_name = 'p'; -- { serverError INCORRECT_DATA }

DROP TABLE tab;

SELECT 'The key is toStartOfFifteenMinutes(t) in UTC';
CREATE TABLE tab (t DateTime('UTC'), x UInt64, PROJECTION p (SELECT toStartOfFifteenMinutes(t), count(), sum(x) GROUP BY toStartOfFifteenMinutes(t))) ENGINE = MergeTree ORDER BY x;
INSERT INTO tab VALUES ('2024-03-30 22:59:59', 1), ('2024-03-30 23:00:00', 2), ('2024-03-31 00:59:59', 4), ('2024-03-31 01:00:00', 8), ('2024-03-31 03:59:59', 16), ('2024-03-31 04:00:00', 32), ('2024-03-31 18:29:59', 64), ('2024-03-31 18:30:00', 128), ('2024-03-31 21:59:59', 256), ('2024-03-31 22:00:00', 512), ('2024-10-27 00:00:00', 1024), ('2024-10-27 00:59:59', 2048), ('2024-10-27 01:00:00', 4096), ('2024-10-27 01:59:59', 8192), ('2024-10-27 02:00:00', 16384);
-- Asia/Kathmandu is 5:45 from UTC.
SELECT 'toDate(t, \'Asia/Kolkata\')', groupArray((k, c, s)) FROM (SELECT toDate(t, 'Asia/Kolkata') AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toHour(t, \'Asia/Kolkata\')', groupArray((k, c, s)) FROM (SELECT toHour(t, 'Asia/Kolkata') AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toDate(t, \'Asia/Kathmandu\')', groupArray((k, c, s)) FROM (SELECT toDate(t, 'Asia/Kathmandu') AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toHour(t, \'Asia/Kathmandu\')', groupArray((k, c, s)) FROM (SELECT toHour(t, 'Asia/Kathmandu') AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';

DROP TABLE tab;

SELECT 'The key is toStartOfTenMinutes(t) in UTC';
CREATE TABLE tab (t DateTime('UTC'), x UInt64, PROJECTION p (SELECT toStartOfTenMinutes(t), count(), sum(x) GROUP BY toStartOfTenMinutes(t))) ENGINE = MergeTree ORDER BY x;
INSERT INTO tab VALUES ('2024-03-30 22:59:59', 1), ('2024-03-30 23:00:00', 2), ('2024-03-31 00:59:59', 4), ('2024-03-31 01:00:00', 8), ('2024-03-31 03:59:59', 16), ('2024-03-31 04:00:00', 32), ('2024-03-31 18:29:59', 64), ('2024-03-31 18:30:00', 128), ('2024-03-31 21:59:59', 256), ('2024-03-31 22:00:00', 512), ('2024-10-27 00:00:00', 1024), ('2024-10-27 00:59:59', 2048), ('2024-10-27 01:00:00', 4096), ('2024-10-27 01:59:59', 8192), ('2024-10-27 02:00:00', 16384);
SELECT 'toDate(t, \'Asia/Kolkata\')', groupArray((k, c, s)) FROM (SELECT toDate(t, 'Asia/Kolkata') AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT toDate(t, 'Asia/Kathmandu') AS k, count() FROM tab GROUP BY k SETTINGS force_optimize_projection_name = 'p'; -- { serverError INCORRECT_DATA }
SELECT toHour(t, 'Asia/Kathmandu') AS k, count() FROM tab GROUP BY k SETTINGS force_optimize_projection_name = 'p'; -- { serverError INCORRECT_DATA }

DROP TABLE tab;

SELECT 'The key is toStartOfMinute(t) in Europe/Berlin, the clock is moved on 2024-03-31 and 2024-10-27';
CREATE TABLE tab (t DateTime('Europe/Berlin'), x UInt64, PROJECTION p (SELECT toStartOfMinute(t), count(), sum(x) GROUP BY toStartOfMinute(t))) ENGINE = MergeTree ORDER BY x;
INSERT INTO tab VALUES (toDateTime('2024-03-30 22:59:59', 'UTC'), 1), (toDateTime('2024-03-30 23:00:00', 'UTC'), 2), (toDateTime('2024-03-31 00:59:59', 'UTC'), 4), (toDateTime('2024-03-31 01:00:00', 'UTC'), 8), (toDateTime('2024-03-31 03:59:59', 'UTC'), 16), (toDateTime('2024-03-31 04:00:00', 'UTC'), 32), (toDateTime('2024-03-31 18:29:59', 'UTC'), 64), (toDateTime('2024-03-31 18:30:00', 'UTC'), 128), (toDateTime('2024-03-31 21:59:59', 'UTC'), 256), (toDateTime('2024-03-31 22:00:00', 'UTC'), 512), (toDateTime('2024-10-27 00:00:00', 'UTC'), 1024), (toDateTime('2024-10-27 00:59:59', 'UTC'), 2048), (toDateTime('2024-10-27 01:00:00', 'UTC'), 4096), (toDateTime('2024-10-27 01:59:59', 'UTC'), 8192), (toDateTime('2024-10-27 02:00:00', 'UTC'), 16384);
SELECT 'toDate(t)', groupArray((k, c, s)) FROM (SELECT toDate(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toStartOfDay(t)', groupArray((k, c, s)) FROM (SELECT toStartOfDay(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toHour(t)', groupArray((k, c, s)) FROM (SELECT toHour(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toStartOfHour(t)', groupArray((k, c, s)) FROM (SELECT toStartOfHour(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toStartOfInterval(t, INTERVAL 3 HOUR)', groupArray((k, c, s)) FROM (SELECT toStartOfInterval(t, INTERVAL 3 HOUR) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toDate(t, \'UTC\')', groupArray((k, c, s)) FROM (SELECT toDate(t, 'UTC') AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';

DROP TABLE tab;

SELECT 'The key is toStartOfHour(t) in Australia/Lord_Howe, the clock is moved by 30 minutes on 2024-04-06 and 2024-10-05';
CREATE TABLE tab (t DateTime('Australia/Lord_Howe'), x UInt64, PROJECTION p (SELECT toStartOfHour(t), count(), sum(x) GROUP BY toStartOfHour(t))) ENGINE = MergeTree ORDER BY x;
INSERT INTO tab VALUES (toDateTime('2024-04-06 12:59:59', 'UTC'), 1), (toDateTime('2024-04-06 13:00:00', 'UTC'), 2), (toDateTime('2024-04-06 14:59:59', 'UTC'), 4), (toDateTime('2024-04-06 15:00:00', 'UTC'), 8), (toDateTime('2024-04-06 15:29:59', 'UTC'), 16), (toDateTime('2024-04-06 15:30:00', 'UTC'), 32), (toDateTime('2024-04-07 13:29:59', 'UTC'), 64), (toDateTime('2024-04-07 13:30:00', 'UTC'), 128), (toDateTime('2024-10-05 15:29:59', 'UTC'), 256), (toDateTime('2024-10-05 15:30:00', 'UTC'), 512), (toDateTime('2024-10-05 15:59:59', 'UTC'), 1024), (toDateTime('2024-10-05 16:00:00', 'UTC'), 2048);
SELECT 'toDate(t)', groupArray((k, c, s)) FROM (SELECT toDate(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toHour(t)', groupArray((k, c, s)) FROM (SELECT toHour(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toStartOfInterval(t, INTERVAL 2 HOUR)', groupArray((k, c, s)) FROM (SELECT toStartOfInterval(t, INTERVAL 2 HOUR) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';

DROP TABLE tab;

SELECT 'The key is toStartOfHour(t) in Antarctica/Troll, the clock is moved back by two hours on 2024-10-27';
CREATE TABLE tab (t DateTime('Antarctica/Troll'), x UInt64, PROJECTION p (SELECT toStartOfHour(t), count(), sum(x) GROUP BY toStartOfHour(t))) ENGINE = MergeTree ORDER BY x;
INSERT INTO tab VALUES (toDateTime('2024-10-26 23:59:59', 'UTC'), 1), (toDateTime('2024-10-27 00:00:00', 'UTC'), 2), (toDateTime('2024-10-27 00:30:00', 'UTC'), 4), (toDateTime('2024-10-27 01:00:00', 'UTC'), 8), (toDateTime('2024-10-27 01:30:00', 'UTC'), 16), (toDateTime('2024-10-27 02:00:00', 'UTC'), 32);
SELECT 'toDate(t)', groupArray((k, c, s)) FROM (SELECT toDate(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toHour(t)', groupArray((k, c, s)) FROM (SELECT toHour(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 't >= toDateTime(\'2024-10-27 00:00:00\', \'UTC\')', count(), sum(x) FROM tab WHERE t >= toDateTime('2024-10-27 00:00:00', 'UTC') SETTINGS force_optimize_projection_name = 'p';

DROP TABLE tab;

SELECT 'The key is toStartOfInterval(t, INTERVAL 2 HOUR) in Antarctica/Troll';
CREATE TABLE tab (t DateTime('Antarctica/Troll'), x UInt64, PROJECTION p (SELECT toStartOfInterval(t, INTERVAL 2 HOUR), count(), sum(x) GROUP BY toStartOfInterval(t, INTERVAL 2 HOUR))) ENGINE = MergeTree ORDER BY x;
INSERT INTO tab VALUES (toDateTime('2024-10-26 23:59:59', 'UTC'), 1), (toDateTime('2024-10-27 00:00:00', 'UTC'), 2), (toDateTime('2024-10-27 00:30:00', 'UTC'), 4), (toDateTime('2024-10-27 01:00:00', 'UTC'), 8), (toDateTime('2024-10-27 01:30:00', 'UTC'), 16), (toDateTime('2024-10-27 02:00:00', 'UTC'), 32);
-- The clock shows 01:00 again after 03:00, and the key of this hour is the midnight, which is less than the key of the hours
-- before it. A key that decreases does not compute a comparison.
SELECT toDateTime(t, 'UTC') AS utc, toStartOfInterval(t, INTERVAL 2 HOUR) AS k, toDateTime(k, 'UTC') AS k_utc FROM tab ORDER BY t SETTINGS optimize_use_projections = 0;
SELECT count() FROM tab WHERE t >= toDateTime('2024-10-27 00:00:00', 'UTC') SETTINGS force_optimize_projection_name = 'p'; -- { serverError INCORRECT_DATA }

DROP TABLE tab;

SELECT 'The key is toStartOfInterval(t, INTERVAL 20 MINUTE) in Pacific/Kiritimati, the clock is moved by 40 minutes on 1979-10-01';
CREATE TABLE tab (t DateTime('Pacific/Kiritimati'), x UInt64, PROJECTION p (SELECT toStartOfInterval(t, INTERVAL 20 MINUTE), count(), sum(x) GROUP BY toStartOfInterval(t, INTERVAL 20 MINUTE))) ENGINE = MergeTree ORDER BY x;
INSERT INTO tab SELECT toDateTime('1979-09-30 00:00:00', 'UTC') + number * 600, number FROM numbers(432);
SELECT 'toDate(t)', groupArray((k, c, s)) FROM (SELECT toDate(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
-- On that day the hours on the clock do not start together with the parts of the key, although the midnights do.
-- The result is the same whether the projection is preferred or not read.
SELECT 'toHour(t)', (SELECT groupArray((k, c, s)) FROM (SELECT toHour(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS preferred_optimize_projection_name = 'p') = (SELECT groupArray((k, c, s)) FROM (SELECT toHour(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS optimize_use_projections = 0);

DROP TABLE tab;
