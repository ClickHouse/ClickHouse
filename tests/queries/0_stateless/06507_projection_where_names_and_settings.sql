-- A projection with `WHERE` is used only when the query filter has the same value for each row.

-- parallel replicas do not read a column with a name like `__table1.a`, and they give other argument names to `formatRow`
SET enable_parallel_replicas = 0;
SET optimize_use_projections = 1, prefer_optimize_projection = 1, optimize_use_implicit_projections = 0, optimize_read_in_order = 0;
-- the implicit time zone of `fromUnixTimestamp` with one argument has to be the same as in the projection
SET session_timezone = '';

DROP TABLE IF EXISTS t_name;
DROP TABLE IF EXISTS t_row;
DROP TABLE IF EXISTS t_date;
DROP TABLE IF EXISTS t_unix;
DROP TABLE IF EXISTS t_unix_one_argument;

SELECT 'a column named as the identifier of another column';
CREATE TABLE t_name
(
    a UInt8,
    `__table1.a` UInt8,
    k UInt8,
    PROJECTION p_agg (SELECT k, count() WHERE a = 1 GROUP BY k),
    PROJECTION p_normal (SELECT a, `__table1.a`, k WHERE a = 1 ORDER BY k)
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_name VALUES (1, 0, 1), (0, 1, 2), (0, 1, 3);

SELECT count() FROM t_name WHERE `__table1.a` = 1;
SELECT DISTINCT k FROM t_name WHERE `__table1.a` = 1 ORDER BY k;
SELECT k FROM t_name WHERE `__table1.a` = 1 ORDER BY k;

SELECT 'the column of the projection';
SELECT count() FROM t_name WHERE a = 1 SETTINGS force_optimize_projection = 1;
SELECT DISTINCT k FROM t_name WHERE a = 1 ORDER BY k SETTINGS force_optimize_projection = 1;
SELECT k FROM t_name WHERE a = 1 ORDER BY k SETTINGS force_optimize_projection = 1;

SELECT 'formatRowNoNewline with another argument name';
CREATE TABLE t_row
(
    x UInt8,
    k UInt8,
    PROJECTION p_agg (SELECT k, count() WHERE formatRowNoNewline('JSONEachRow', x) > '{"x":2}' GROUP BY k),
    PROJECTION p_normal (SELECT x, k WHERE formatRowNoNewline('JSONEachRow', x) > '{"x":2}' ORDER BY k)
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_row VALUES (1, 1), (2, 2), (3, 3);

SELECT count() FROM t_row WHERE formatRowNoNewline('JSONEachRow', x AS y) > '{"x":2}';
SELECT DISTINCT k FROM t_row WHERE formatRowNoNewline('JSONEachRow', x AS y) > '{"x":2}' ORDER BY k;
SELECT k FROM t_row WHERE formatRowNoNewline('JSONEachRow', x AS y) > '{"x":2}' ORDER BY k;

-- `%M` is the name of the month in the projections, and the minutes in the queries
SELECT 'formatDateTime with another setting';
CREATE TABLE t_date
(
    d DateTime('UTC'),
    k UInt8,
    PROJECTION p_agg (SELECT k, count() WHERE formatDateTime(d, '%M') < 'J' GROUP BY k),
    PROJECTION p_normal (SELECT d, k WHERE formatDateTime(d, '%M') < 'J' ORDER BY k)
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_date VALUES ('2024-01-10 00:05:00', 1), ('2024-06-10 00:05:00', 2), ('2024-04-10 00:05:00', 3);

SELECT count() FROM t_date WHERE formatDateTime(d, '%M') < 'J' SETTINGS formatdatetime_parsedatetime_m_is_month_name = 0;
SELECT DISTINCT k FROM t_date WHERE formatDateTime(d, '%M') < 'J' ORDER BY k SETTINGS formatdatetime_parsedatetime_m_is_month_name = 0;
SELECT k FROM t_date WHERE formatDateTime(d, '%M') < 'J' ORDER BY k SETTINGS formatdatetime_parsedatetime_m_is_month_name = 0;

SELECT 'fromUnixTimestamp with another setting';
CREATE TABLE t_unix
(
    ts UInt32,
    k UInt8,
    PROJECTION p_agg (SELECT k, count() WHERE fromUnixTimestamp(ts, '%M') < 'J' GROUP BY k),
    PROJECTION p_normal (SELECT ts, k WHERE fromUnixTimestamp(ts, '%M') < 'J' ORDER BY k)
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_unix SELECT toUnixTimestamp(d), k FROM t_date;

SELECT count() FROM t_unix WHERE fromUnixTimestamp(ts, '%M') < 'J' SETTINGS formatdatetime_parsedatetime_m_is_month_name = 0;
SELECT DISTINCT k FROM t_unix WHERE fromUnixTimestamp(ts, '%M') < 'J' ORDER BY k SETTINGS formatdatetime_parsedatetime_m_is_month_name = 0;
SELECT k FROM t_unix WHERE fromUnixTimestamp(ts, '%M') < 'J' ORDER BY k SETTINGS formatdatetime_parsedatetime_m_is_month_name = 0;

SELECT 'fromUnixTimestamp with one argument does not depend on the setting';
CREATE TABLE t_unix_one_argument
(
    ts UInt32,
    k UInt8,
    PROJECTION p (SELECT k, count() WHERE fromUnixTimestamp(ts) < '2024-03-01 00:00:00' GROUP BY k)
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_unix_one_argument SELECT ts, k FROM t_unix;

SELECT count() FROM t_unix_one_argument WHERE fromUnixTimestamp(ts) < '2024-03-01 00:00:00'
SETTINGS formatdatetime_parsedatetime_m_is_month_name = 0, force_optimize_projection = 1;

DROP TABLE t_name;
DROP TABLE t_row;
DROP TABLE t_date;
DROP TABLE t_unix;
DROP TABLE t_unix_one_argument;
