-- Random settings limits: optimize_use_projections=(1, 1)
-- A function of a calendar day of a `DateTime` is computed from a key of an aggregate projection that is the day of it.
-- Every query names the projection it has to read, and the results are the same as without projections.

-- With parallel replicas, a query cannot name the projection it has to read.
SET enable_parallel_replicas = 0;

DROP TABLE IF EXISTS tab;

SELECT 'The key is toStartOfDay(t) in UTC';
CREATE TABLE tab (t DateTime('UTC'), x UInt64, PROJECTION p (SELECT toStartOfDay(t), count(), sum(x) GROUP BY toStartOfDay(t))) ENGINE = MergeTree ORDER BY x;
INSERT INTO tab VALUES (0, 1), (10000, 2), (90000, 4), (1709251199, 8), (1709251200, 16), (1711841400, 32), (1711886400, 64), (1735502400, 128), (1735527600, 256), (1735687800, 512), (1735704000, 1024);

SELECT 'CAST(t AS DATE)', groupArray((k, c, s)) FROM (SELECT CAST(t AS DATE) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 't::Date', groupArray((k, c, s)) FROM (SELECT t::Date AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toDate(t)', groupArray((k, c, s)) FROM (SELECT toDate(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toDate(t, \'UTC\')', groupArray((k, c, s)) FROM (SELECT toDate(t, 'UTC') AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toDate32(t)', groupArray((k, c, s)) FROM (SELECT toDate32(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'CAST(t AS Date32)', groupArray((k, c, s)) FROM (SELECT CAST(t AS Date32) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toMonday(t)', groupArray((k, c, s)) FROM (SELECT toMonday(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toStartOfWeek(t)', groupArray((k, c, s)) FROM (SELECT toStartOfWeek(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toStartOfWeek(t, 1)', groupArray((k, c, s)) FROM (SELECT toStartOfWeek(t, 1) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toStartOfMonth(t)', groupArray((k, c, s)) FROM (SELECT toStartOfMonth(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toLastDayOfMonth(t)', groupArray((k, c, s)) FROM (SELECT toLastDayOfMonth(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toStartOfQuarter(t)', groupArray((k, c, s)) FROM (SELECT toStartOfQuarter(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toStartOfYear(t)', groupArray((k, c, s)) FROM (SELECT toStartOfYear(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toYear(t)', groupArray((k, c, s)) FROM (SELECT toYear(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toYYYYMM(t)', groupArray((k, c, s)) FROM (SELECT toYYYYMM(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toYYYYMMDD(t)', groupArray((k, c, s)) FROM (SELECT toYYYYMMDD(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toDayOfWeek(t)', groupArray((k, c, s)) FROM (SELECT toDayOfWeek(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toDayOfWeek(t, 1)', groupArray((k, c, s)) FROM (SELECT toDayOfWeek(t, 1) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toISOWeek(t)', groupArray((k, c, s)) FROM (SELECT toISOWeek(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toYearWeek(t, 3)', groupArray((k, c, s)) FROM (SELECT toYearWeek(t, 3) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toRelativeWeekNum(t)', groupArray((k, c, s)) FROM (SELECT toRelativeWeekNum(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';

SELECT 'Several keys', groupArray((k1, k2, k3, c, s)) FROM (SELECT toYear(t) AS k1, toQuarter(t) AS k2, toDayOfMonth(t) AS k3, count() AS c, sum(x) AS s FROM tab GROUP BY k1, k2, k3 ORDER BY k1, k2, k3) SETTINGS force_optimize_projection_name = 'p';
SELECT 'With the key itself', groupArray((k1, k2, c, s)) FROM (SELECT toStartOfDay(t) AS k1, toDate(t) AS k2, count() AS c, sum(x) AS s FROM tab GROUP BY k1, k2 ORDER BY k1, k2) SETTINGS force_optimize_projection_name = 'p';
SELECT 'An expression of the day', groupArray((k, c, s)) FROM (SELECT toString(toDate(t)) || '!' AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'A filter', count(), sum(x) FROM tab WHERE CAST(t AS DATE) >= '2024-03-01' AND toMonday(t) < '2024-12-30' SETTINGS force_optimize_projection_name = 'p';
SELECT 'A filter and a key', groupArray((k, c, s)) FROM (SELECT toStartOfMonth(t) AS k, count() AS c, sum(x) AS s FROM tab WHERE toDate(t) != '2024-03-31' GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'DISTINCT', groupArray(k) FROM (SELECT DISTINCT CAST(t AS DATE) AS k FROM tab ORDER BY k) SETTINGS force_optimize_projection_name = 'p';

-- A comparison of `t` with a boundary between days is computed from the key. `optimize_time_filter_with_preimage` rewrites
-- a comparison of `toYear(t)`, `toYYYYMM(t)` or `toStartOfMonth(t)` with a number or a date to such comparisons of `t`.
SELECT 'A range of days', count(), sum(x) FROM tab WHERE t >= '2024-03-01 00:00:00' AND t < '2024-04-01 00:00:00' SETTINGS force_optimize_projection_name = 'p';
SELECT 'BETWEEN', count(), sum(x) FROM tab WHERE t BETWEEN '2024-03-01 00:00:00' AND '2024-03-31 23:59:59' SETTINGS force_optimize_projection_name = 'p';
SELECT 'Constants on the left', count(), sum(x) FROM tab WHERE '2024-03-01 00:00:00' <= t AND '2024-12-30 23:59:59' >= t SETTINGS force_optimize_projection_name = 'p';
SELECT 'Constants of other types', count(), sum(x) FROM tab WHERE t >= toDateTime('2024-03-01 00:00:00', 'UTC') AND t < toDateTime('2024-12-31 09:00:00', 'Asia/Tokyo') AND t < toDate('2024-12-30') SETTINGS force_optimize_projection_name = 'p';
SELECT 'toYear(t) = 2024', count(), sum(x) FROM tab WHERE toYear(t) = 2024 SETTINGS force_optimize_projection_name = 'p';
SELECT 'toYYYYMM(t) != 202403', groupArray((k, c, s)) FROM (SELECT toYear(t) AS k, count() AS c, sum(x) AS s FROM tab WHERE toYYYYMM(t) != 202403 GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toStartOfMonth(t) >= toDate(...)', count(), sum(x) FROM tab WHERE toStartOfMonth(t) >= toDate('2024-03-01') AND toStartOfMonth(t) <= toDate('2024-12-01') SETTINGS force_optimize_projection_name = 'p';
SELECT 'A range of days and a key', groupArray((k, c, s)) FROM (SELECT CAST(t AS DATE) AS k, count() AS c, sum(x) AS s FROM tab WHERE t >= '1970-01-02 00:00:00' AND t <= '2024-03-30 23:59:59' GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';

-- The constant is not a boundary between days.
SELECT count() FROM tab WHERE t >= '2024-03-01 12:00:00' SETTINGS force_optimize_projection_name = 'p'; -- { serverError INCORRECT_DATA }
SELECT count() FROM tab WHERE t > '2024-03-01 00:00:00' SETTINGS force_optimize_projection_name = 'p'; -- { serverError INCORRECT_DATA }
SELECT count() FROM tab WHERE t <= '2024-03-01 00:00:00' SETTINGS force_optimize_projection_name = 'p'; -- { serverError INCORRECT_DATA }
SELECT count() FROM tab WHERE t >= '2024-03-01 00:00:00' SETTINGS force_optimize_projection_name = 'p', optimize_use_projection_time_keys = 0; -- { serverError INCORRECT_DATA }

-- Another time zone, a unit smaller than a day, and a function that takes the day in the time zone of the server.
SELECT toDate(t, 'Asia/Tokyo') AS k, count() FROM tab GROUP BY k SETTINGS force_optimize_projection_name = 'p'; -- { serverError INCORRECT_DATA }
SELECT toStartOfHour(t) AS k, count() FROM tab GROUP BY k SETTINGS force_optimize_projection_name = 'p'; -- { serverError INCORRECT_DATA }
SELECT toDaysSinceYearZero(t) AS k, count() FROM tab GROUP BY k SETTINGS force_optimize_projection_name = 'p'; -- { serverError INCORRECT_DATA }
SELECT toDate(t) AS k, count() FROM tab GROUP BY k SETTINGS force_optimize_projection_name = 'p', optimize_use_projection_time_keys = 0; -- { serverError INCORRECT_DATA }

DROP TABLE tab;

SELECT 'The key is CAST(t AS DATE) in UTC';
CREATE TABLE tab (t DateTime('UTC'), x UInt64, PROJECTION p (SELECT CAST(t AS DATE), count(), sum(x) GROUP BY CAST(t AS DATE))) ENGINE = MergeTree ORDER BY x;
INSERT INTO tab VALUES (0, 1), (10000, 2), (90000, 4), (1709251199, 8), (1709251200, 16), (1711841400, 32), (1711886400, 64), (1735502400, 128), (1735527600, 256), (1735687800, 512), (1735704000, 1024);

SELECT 'CAST(t AS Date)', groupArray((k, c, s)) FROM (SELECT CAST(t AS Date) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'CAST(t, \'Date\')', groupArray((k, c, s)) FROM (SELECT CAST(t, 'Date') AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toDate(t)', groupArray((k, c, s)) FROM (SELECT toDate(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toStartOfDay(t)', groupArray((k, c, s)) FROM (SELECT toStartOfDay(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toStartOfWeek(t, 1)', groupArray((k, c, s)) FROM (SELECT toStartOfWeek(t, 1) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toYYYYMM(t)', groupArray((k, c, s)) FROM (SELECT toYYYYMM(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';

DROP TABLE tab;

-- To the east of UTC, the first hours of 1970-01-01 UTC are before the first midnight that `DateTime` can hold.
-- `toDate` gives 1970-01-01 for them, so a key with it computes every function.
SELECT 'The key is toDate(t) in Europe/Amsterdam';
CREATE TABLE tab (t DateTime('Europe/Amsterdam'), x UInt64, PROJECTION p (SELECT toDate(t), count(), sum(x) GROUP BY toDate(t))) ENGINE = MergeTree ORDER BY x;
INSERT INTO tab VALUES (0, 1), (10000, 2), (90000, 4), (1709251199, 8), (1709251200, 16), (1711841400, 32), (1711886400, 64), (1735502400, 128), (1735527600, 256), (1735687800, 512), (1735704000, 1024);

SELECT 'CAST(t AS DATE)', groupArray((k, c, s)) FROM (SELECT CAST(t AS DATE) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toStartOfDay(t)', groupArray((k, c, s)) FROM (SELECT toStartOfDay(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toStartOfDay(t, \'Europe/Amsterdam\')', groupArray((k, c, s)) FROM (SELECT toStartOfDay(t, 'Europe/Amsterdam') AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toStartOfMonth(t)', groupArray((k, c, s)) FROM (SELECT toStartOfMonth(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toYear(t)', groupArray((k, c, s)) FROM (SELECT toYear(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toWeek(t, 3)', groupArray((k, c, s)) FROM (SELECT toWeek(t, 3) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'A range of days', count(), sum(x) FROM tab WHERE t >= '2024-03-01 00:00:00' AND t <= '2024-03-31 23:59:59' SETTINGS force_optimize_projection_name = 'p';
SELECT 'toYear(t) = 2024', count(), sum(x) FROM tab WHERE toYear(t) = 2024 SETTINGS force_optimize_projection_name = 'p';
SELECT 'From the first midnight', count(), sum(x) FROM tab WHERE t >= '1970-01-02 00:00:00' SETTINGS force_optimize_projection_name = 'p';

DROP TABLE tab;

-- `toStartOfDay` gives the start of 1970-01-02 for them, so its key cannot tell the first two days apart.
SELECT 'The key is toStartOfDay(t) in Europe/Amsterdam';
CREATE TABLE tab (t DateTime('Europe/Amsterdam'), x UInt64, PROJECTION p (SELECT toStartOfDay(t), count(), sum(x) GROUP BY toStartOfDay(t))) ENGINE = MergeTree ORDER BY x;
INSERT INTO tab VALUES (0, 1), (10000, 2), (90000, 4), (1709251199, 8), (1709251200, 16), (1711841400, 32), (1711886400, 64), (1735502400, 128), (1735527600, 256), (1735687800, 512), (1735704000, 1024);

SELECT 'toStartOfMonth(t)', groupArray((k, c, s)) FROM (SELECT toStartOfMonth(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toYear(t)', groupArray((k, c, s)) FROM (SELECT toYear(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT toDate(t) AS k, count() FROM tab GROUP BY k SETTINGS force_optimize_projection_name = 'p'; -- { serverError INCORRECT_DATA }
SELECT CAST(t AS DATE) AS k, count() FROM tab GROUP BY k SETTINGS force_optimize_projection_name = 'p'; -- { serverError INCORRECT_DATA }
SELECT 'toDate(t) without the projection', groupArray((k, c, s)) FROM (SELECT toDate(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k);
SELECT 'A range of days', count(), sum(x) FROM tab WHERE t >= '2024-03-01 00:00:00' AND t <= '2024-03-31 23:59:59' SETTINGS force_optimize_projection_name = 'p';
-- The moments before the first midnight have its key.
SELECT count() FROM tab WHERE t >= '1970-01-02 00:00:00' SETTINGS force_optimize_projection_name = 'p'; -- { serverError INCORRECT_DATA }
SELECT 'From the first midnight without the projection', count(), sum(x) FROM tab WHERE t >= '1970-01-02 00:00:00';

DROP TABLE tab;

-- To the west of UTC, the first hours of 1970-01-01 UTC are in 1969, and both `toStartOfDay` and `toDate` give the first day of 1970 for them.
SELECT 'The key is toStartOfDay(t) in America/New_York';
CREATE TABLE tab (t DateTime('America/New_York'), x UInt64, PROJECTION p (SELECT toStartOfDay(t), count(), sum(x) GROUP BY toStartOfDay(t))) ENGINE = MergeTree ORDER BY x;
INSERT INTO tab VALUES (0, 1), (10000, 2), (90000, 4), (1709251199, 8), (1709251200, 16), (1711841400, 32), (1711886400, 64), (1735502400, 128), (1735527600, 256), (1735687800, 512), (1735704000, 1024);

SELECT 'CAST(t AS DATE)', groupArray((k, c, s)) FROM (SELECT CAST(t AS DATE) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toDate(t)', groupArray((k, c, s)) FROM (SELECT toDate(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toStartOfMonth(t)', groupArray((k, c, s)) FROM (SELECT toStartOfMonth(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
-- `toYear` gives 1969 for them.
SELECT toYear(t) AS k, count() FROM tab GROUP BY k SETTINGS force_optimize_projection_name = 'p'; -- { serverError INCORRECT_DATA }
SELECT 'toYear(t) without the projection', groupArray((k, c, s)) FROM (SELECT toYear(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k);

DROP TABLE tab;

SELECT 'The keys take the day in other time zones than the type has';
CREATE TABLE tab
(
    t DateTime('UTC'),
    x UInt64,
    PROJECTION p1 (SELECT toDate(t, 'Asia/Tokyo'), count(), sum(x) GROUP BY toDate(t, 'Asia/Tokyo')),
    PROJECTION p2 (SELECT toStartOfDay(t, 'America/New_York'), count(), sum(x) GROUP BY toStartOfDay(t, 'America/New_York'))
)
ENGINE = MergeTree ORDER BY x;
INSERT INTO tab VALUES (0, 1), (10000, 2), (90000, 4), (1709251199, 8), (1709251200, 16), (1711841400, 32), (1711886400, 64), (1735502400, 128), (1735527600, 256), (1735687800, 512), (1735704000, 1024);

SELECT 'toStartOfDay(t, \'Asia/Tokyo\')', groupArray((k, c, s)) FROM (SELECT toStartOfDay(t, 'Asia/Tokyo') AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p1';
SELECT 'toStartOfWeek(t, 1, \'Asia/Tokyo\')', groupArray((k, c, s)) FROM (SELECT toStartOfWeek(t, 1, 'Asia/Tokyo') AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p1';
SELECT 'toYYYYMM(t, \'Asia/Tokyo\')', groupArray((k, c, s)) FROM (SELECT toYYYYMM(t, 'Asia/Tokyo') AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p1';
SELECT 'toDate(t, \'America/New_York\')', groupArray((k, c, s)) FROM (SELECT toDate(t, 'America/New_York') AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p2';
SELECT 'toStartOfMonth(t, \'America/New_York\')', groupArray((k, c, s)) FROM (SELECT toStartOfMonth(t, 'America/New_York') AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p2';
-- A boundary between days of the time zone of the key, written in the time zone of the type.
SELECT 'From a midnight in Asia/Tokyo', count(), sum(x) FROM tab WHERE t >= '2024-02-29 15:00:00' SETTINGS force_optimize_projection_name = 'p1';
SELECT 'Before a midnight in America/New_York', count(), sum(x) FROM tab WHERE t < '2024-03-01 05:00:00' SETTINGS force_optimize_projection_name = 'p2';
SELECT count() FROM tab WHERE t >= '2024-03-01 00:00:00' SETTINGS force_optimize_projection_name = 'p1'; -- { serverError INCORRECT_DATA }
SELECT count() FROM tab WHERE t >= '2024-03-01 00:00:00' SETTINGS force_optimize_projection_name = 'p2'; -- { serverError INCORRECT_DATA }
SELECT toDate(t) AS k, count() FROM tab GROUP BY k SETTINGS force_optimize_projection_name = 'p1'; -- { serverError INCORRECT_DATA }
SELECT toDate(t) AS k, count() FROM tab GROUP BY k SETTINGS force_optimize_projection_name = 'p2'; -- { serverError INCORRECT_DATA }

DROP TABLE tab;

SELECT 'The key is one of the keys';
CREATE TABLE tab (t DateTime('UTC'), y UInt8, x UInt64, PROJECTION p (SELECT y, toDate32(t), count(), sum(x) GROUP BY y, toDate32(t))) ENGINE = MergeTree ORDER BY x;
INSERT INTO tab VALUES (0, 0, 1), (10000, 1, 2), (90000, 0, 4), (1709251199, 1, 8), (1709251200, 0, 16), (1711841400, 1, 32), (1711886400, 0, 64), (1735502400, 1, 128), (1735527600, 0, 256), (1735687800, 1, 512), (1735704000, 0, 1024);

SELECT 'toStartOfYear(t), y', groupArray((k, y, c, s)) FROM (SELECT toStartOfYear(t) AS k, y, count() AS c, sum(x) AS s FROM tab GROUP BY k, y ORDER BY k, y) SETTINGS force_optimize_projection_name = 'p';
SELECT 'CAST(t AS DATE)', groupArray((k, c, s)) FROM (SELECT CAST(t AS DATE) AS k, count() AS c, sum(x) AS s FROM tab WHERE y = 1 GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';

DROP TABLE tab;

SELECT 'The partition key is toDate(t)';
CREATE TABLE tab (t DateTime('UTC'), x UInt64) ENGINE = MergeTree PARTITION BY toDate(t) ORDER BY x;
INSERT INTO tab VALUES (0, 1), (10000, 2), (90000, 4), (1709251199, 8), (1709251200, 16), (1711841400, 32);

SELECT 'CAST(t AS DATE)', groupArray((k, c)) FROM (SELECT CAST(t AS DATE) AS k, count() AS c FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = '_minmax_count_projection', optimize_use_implicit_projections = 1;
SELECT 'toStartOfMonth(t)', groupArray((k, c)) FROM (SELECT toStartOfMonth(t) AS k, count() AS c FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = '_minmax_count_projection', optimize_use_implicit_projections = 1;

DROP TABLE tab;
