-- Random settings limits: optimize_use_projections=(1, 1)
-- A function of a calendar day is computed from a key of an aggregate projection that is a longer unit of time, such as
-- the month, if it has one value over the unit. A comparison of the time with a moment that starts a group of the projection
-- is computed from any key that does not decrease with time, also from a number such as `toYear(t)`.
-- Every query names the projection it has to read, and the results are the same as without projections.

-- With parallel replicas, a query cannot name the projection it has to read.
SET enable_parallel_replicas = 0;

DROP TABLE IF EXISTS tab;


SELECT 'The key is toStartOfMonth(t)';
CREATE TABLE tab (t DateTime('UTC'), x UInt64, PROJECTION p (SELECT toStartOfMonth(t), count(), sum(x) GROUP BY toStartOfMonth(t))) ENGINE = MergeTree ORDER BY x;
INSERT INTO tab VALUES ('2023-12-31 23:59:59', 1), ('2024-01-01 00:00:00', 2), ('2024-02-29 12:00:00', 4), ('2024-03-31 23:59:59', 8), ('2024-04-01 00:00:00', 16), ('2024-06-30 23:59:59', 32), ('2024-07-01 00:00:00', 64), ('2024-12-29 23:59:59', 128), ('2024-12-30 00:00:00', 256), ('2024-12-31 23:59:59', 512), ('2025-01-01 00:00:00', 1024);
SELECT 'toStartOfQuarter(t)', groupArray((k, c, s)) FROM (SELECT toStartOfQuarter(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toStartOfYear(t)', groupArray((k, c, s)) FROM (SELECT toStartOfYear(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toLastDayOfMonth(t)', groupArray((k, c, s)) FROM (SELECT toLastDayOfMonth(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toYear(t)', groupArray((k, c, s)) FROM (SELECT toYear(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toQuarter(t)', groupArray((k, c, s)) FROM (SELECT toQuarter(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toMonth(t)', groupArray((k, c, s)) FROM (SELECT toMonth(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toYYYYMM(t)', groupArray((k, c, s)) FROM (SELECT toYYYYMM(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'dateTrunc(\'quarter\', t)', groupArray((k, c, s)) FROM (SELECT dateTrunc('quarter', t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'dateTrunc(\'year\', t)', groupArray((k, c, s)) FROM (SELECT dateTrunc('year', t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toYear(t) = 2024', count(), sum(x) FROM tab WHERE toYear(t) = 2024 SETTINGS force_optimize_projection_name = 'p';
SELECT 't >= \'2024-04-01 00:00:00\' AND t < \'2025-01-01 00:00:00\'', count(), sum(x) FROM tab WHERE t >= '2024-04-01 00:00:00' AND t < '2025-01-01 00:00:00' SETTINGS force_optimize_projection_name = 'p';

-- A month does not tell the week and the day, and the ISO year starts in the middle of a month.
SELECT toMonday(t) AS k, count() FROM tab GROUP BY k SETTINGS force_optimize_projection_name = 'p'; -- { serverError INCORRECT_DATA }
SELECT toDate(t) AS k, count() FROM tab GROUP BY k SETTINGS force_optimize_projection_name = 'p'; -- { serverError INCORRECT_DATA }
SELECT toISOYear(t) AS k, count() FROM tab GROUP BY k SETTINGS force_optimize_projection_name = 'p'; -- { serverError INCORRECT_DATA }
SELECT count() FROM tab WHERE t >= '2024-12-30 00:00:00' SETTINGS force_optimize_projection_name = 'p'; -- { serverError INCORRECT_DATA }

DROP TABLE tab;

SELECT 'The key is toMonday(t)';
CREATE TABLE tab (t DateTime('UTC'), x UInt64, PROJECTION p (SELECT toMonday(t), count(), sum(x) GROUP BY toMonday(t))) ENGINE = MergeTree ORDER BY x;
INSERT INTO tab VALUES ('2023-12-31 23:59:59', 1), ('2024-01-01 00:00:00', 2), ('2024-02-29 12:00:00', 4), ('2024-03-31 23:59:59', 8), ('2024-04-01 00:00:00', 16), ('2024-06-30 23:59:59', 32), ('2024-07-01 00:00:00', 64), ('2024-12-29 23:59:59', 128), ('2024-12-30 00:00:00', 256), ('2024-12-31 23:59:59', 512), ('2025-01-01 00:00:00', 1024);
SELECT 'toStartOfWeek(t, 1)', groupArray((k, c, s)) FROM (SELECT toStartOfWeek(t, 1) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toISOWeek(t)', groupArray((k, c, s)) FROM (SELECT toISOWeek(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toISOYear(t)', groupArray((k, c, s)) FROM (SELECT toISOYear(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toStartOfISOYear(t)', groupArray((k, c, s)) FROM (SELECT toStartOfISOYear(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toYearWeek(t, 3)', groupArray((k, c, s)) FROM (SELECT toYearWeek(t, 3) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'dateTrunc(\'week\', t)', groupArray((k, c, s)) FROM (SELECT dateTrunc('week', t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 't >= \'2024-01-01 00:00:00\' AND t < \'2024-12-30 00:00:00\'', count(), sum(x) FROM tab WHERE t >= '2024-01-01 00:00:00' AND t < '2024-12-30 00:00:00' SETTINGS force_optimize_projection_name = 'p';

-- A week that starts on Monday does not tell the month, the year, and the week that starts on Sunday.
SELECT toStartOfMonth(t) AS k, count() FROM tab GROUP BY k SETTINGS force_optimize_projection_name = 'p'; -- { serverError INCORRECT_DATA }
SELECT toYear(t) AS k, count() FROM tab GROUP BY k SETTINGS force_optimize_projection_name = 'p'; -- { serverError INCORRECT_DATA }
SELECT toStartOfWeek(t) AS k, count() FROM tab GROUP BY k SETTINGS force_optimize_projection_name = 'p'; -- { serverError INCORRECT_DATA }
SELECT count() FROM tab WHERE t >= '2024-04-01 00:00:00' AND t < '2025-01-01 00:00:00' SETTINGS force_optimize_projection_name = 'p'; -- { serverError INCORRECT_DATA }

DROP TABLE tab;

SELECT 'The key is toStartOfInterval(t, INTERVAL 1 MONTH)';
CREATE TABLE tab (t DateTime('UTC'), x UInt64, PROJECTION p (SELECT toStartOfInterval(t, INTERVAL 1 MONTH), count(), sum(x) GROUP BY toStartOfInterval(t, INTERVAL 1 MONTH))) ENGINE = MergeTree ORDER BY x;
INSERT INTO tab VALUES ('2023-12-31 23:59:59', 1), ('2024-01-01 00:00:00', 2), ('2024-02-29 12:00:00', 4), ('2024-03-31 23:59:59', 8), ('2024-04-01 00:00:00', 16), ('2024-06-30 23:59:59', 32), ('2024-07-01 00:00:00', 64), ('2024-12-29 23:59:59', 128), ('2024-12-30 00:00:00', 256), ('2024-12-31 23:59:59', 512), ('2025-01-01 00:00:00', 1024);
SELECT 'toStartOfInterval(t, INTERVAL 3 MONTH)', groupArray((k, c, s)) FROM (SELECT toStartOfInterval(t, INTERVAL 3 MONTH) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toStartOfInterval(t, INTERVAL 1 YEAR)', groupArray((k, c, s)) FROM (SELECT toStartOfInterval(t, INTERVAL 1 YEAR) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toStartOfMonth(t)', groupArray((k, c, s)) FROM (SELECT toStartOfMonth(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT 'toYear(t)', groupArray((k, c, s)) FROM (SELECT toYear(t) AS k, count() AS c, sum(x) AS s FROM tab GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';
SELECT toStartOfInterval(t, INTERVAL 1 WEEK) AS k, count() FROM tab GROUP BY k SETTINGS force_optimize_projection_name = 'p'; -- { serverError INCORRECT_DATA }
SELECT toDate(t) AS k, count() FROM tab GROUP BY k SETTINGS force_optimize_projection_name = 'p'; -- { serverError INCORRECT_DATA }

DROP TABLE tab;

SELECT 'The key is toYear(t), a number';
CREATE TABLE tab (t DateTime('UTC'), x UInt64, PROJECTION p (SELECT toYear(t), count(), sum(x) GROUP BY toYear(t))) ENGINE = MergeTree ORDER BY x;
INSERT INTO tab VALUES ('2023-12-31 23:59:59', 1), ('2024-01-01 00:00:00', 2), ('2024-02-29 12:00:00', 4), ('2024-03-31 23:59:59', 8), ('2024-04-01 00:00:00', 16), ('2024-06-30 23:59:59', 32), ('2024-07-01 00:00:00', 64), ('2024-12-29 23:59:59', 128), ('2024-12-30 00:00:00', 256), ('2024-12-31 23:59:59', 512), ('2025-01-01 00:00:00', 1024);
-- `optimize_time_filter_with_preimage` turns the filter into a range of `t`, which is computed from the key.
SELECT 'toYear(t) = 2024', count(), sum(x) FROM tab WHERE toYear(t) = 2024 SETTINGS force_optimize_projection_name = 'p';
SELECT 'toYear(t) >= 2024', count(), sum(x) FROM tab WHERE toYear(t) >= 2024 SETTINGS force_optimize_projection_name = 'p';
SELECT 't >= \'2024-01-01 00:00:00\' AND t < \'2025-01-01 00:00:00\'', count(), sum(x) FROM tab WHERE t >= '2024-01-01 00:00:00' AND t < '2025-01-01 00:00:00' SETTINGS force_optimize_projection_name = 'p';
SELECT 't > \'2023-12-31 23:59:59\'', count(), sum(x) FROM tab WHERE t > '2023-12-31 23:59:59' SETTINGS force_optimize_projection_name = 'p';
SELECT 'A filter and a key', groupArray((k, c, s)) FROM (SELECT toYear(t) AS k, count() AS c, sum(x) AS s FROM tab WHERE t < '2025-01-01 00:00:00' GROUP BY k ORDER BY k) SETTINGS force_optimize_projection_name = 'p';

-- A number of the year computes comparisons and nothing else.
SELECT toStartOfYear(t) AS k, count() FROM tab GROUP BY k SETTINGS force_optimize_projection_name = 'p'; -- { serverError INCORRECT_DATA }
SELECT count() FROM tab WHERE t >= '2024-04-01 00:00:00' SETTINGS force_optimize_projection_name = 'p'; -- { serverError INCORRECT_DATA }

DROP TABLE tab;

SELECT 'The key is toYYYYMM(t), a number';
CREATE TABLE tab (t DateTime('UTC'), x UInt64, PROJECTION p (SELECT toYYYYMM(t), count(), sum(x) GROUP BY toYYYYMM(t))) ENGINE = MergeTree ORDER BY x;
INSERT INTO tab VALUES ('2023-12-31 23:59:59', 1), ('2024-01-01 00:00:00', 2), ('2024-02-29 12:00:00', 4), ('2024-03-31 23:59:59', 8), ('2024-04-01 00:00:00', 16), ('2024-06-30 23:59:59', 32), ('2024-07-01 00:00:00', 64), ('2024-12-29 23:59:59', 128), ('2024-12-30 00:00:00', 256), ('2024-12-31 23:59:59', 512), ('2025-01-01 00:00:00', 1024);
SELECT 'toYYYYMM(t) = 202403', count(), sum(x) FROM tab WHERE toYYYYMM(t) = 202403 SETTINGS force_optimize_projection_name = 'p';
SELECT 'toYYYYMM(t) > 202406', count(), sum(x) FROM tab WHERE toYYYYMM(t) > 202406 SETTINGS force_optimize_projection_name = 'p';
-- The number of the month does not compute the year, so this filter needs the range of `t` that `optimize_time_filter_with_preimage` makes of it.
SELECT 'toYear(t) = 2024', count(), sum(x) FROM tab WHERE toYear(t) = 2024 SETTINGS force_optimize_projection_name = 'p', optimize_time_filter_with_preimage = 1;
SELECT 't >= \'2024-07-01 00:00:00\'', count(), sum(x) FROM tab WHERE t >= '2024-07-01 00:00:00' SETTINGS force_optimize_projection_name = 'p';
SELECT count() FROM tab WHERE toDate(t) = '2024-12-30' SETTINGS force_optimize_projection_name = 'p'; -- { serverError INCORRECT_DATA }

DROP TABLE tab;

SELECT 'The key is toMonth(t), which decreases when a year ends';
CREATE TABLE tab (t DateTime('UTC'), x UInt64, PROJECTION p (SELECT toMonth(t), count(), sum(x) GROUP BY toMonth(t))) ENGINE = MergeTree ORDER BY x;
INSERT INTO tab VALUES ('2023-12-31 23:59:59', 1), ('2024-01-01 00:00:00', 2), ('2024-02-29 12:00:00', 4), ('2024-03-31 23:59:59', 8), ('2024-04-01 00:00:00', 16), ('2024-06-30 23:59:59', 32), ('2024-07-01 00:00:00', 64), ('2024-12-29 23:59:59', 128), ('2024-12-30 00:00:00', 256), ('2024-12-31 23:59:59', 512), ('2025-01-01 00:00:00', 1024);
SELECT count() FROM tab WHERE t >= '2024-04-01 00:00:00' SETTINGS force_optimize_projection_name = 'p'; -- { serverError INCORRECT_DATA }

DROP TABLE tab;
