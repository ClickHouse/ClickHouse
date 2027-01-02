-- The comparison rewrites must not convert a constant between a date and a time point when the converted value
-- does not stand for the comparison, and must find equal time points stored as different `Field` types.
-- With `optimize_push_down_not` the negated disjunctions become conjunctions that reach these rewrites.

SET enable_analyzer = 1;
SET optimize_push_down_not = 1;
SET optimize_and_compare_chain = 1;
SET optimize_redundant_comparisons = 1;

DROP TABLE IF EXISTS t_date32;
DROP TABLE IF EXISTS t_date;
DROP TABLE IF EXISTS t_datetime;

-- `Date32` and `DateTime` are compared in the session time zone, not in the zone of the constant.
CREATE TABLE t_date32 (d Date32) ENGINE = Memory;
INSERT INTO t_date32 VALUES ('2020-01-01');

SELECT count() FROM t_date32
WHERE NOT (d <= toDateTime('2020-01-01 00:00:00', 'Asia/Tokyo') OR d >= toDateTime('2020-01-02 00:00:00', 'Asia/Tokyo'))
SETTINGS session_timezone = 'UTC';
SELECT count() FROM t_date32
WHERE d > toDateTime('2020-01-01 00:00:00', 'Asia/Tokyo') AND d < toDateTime('2020-01-02 00:00:00', 'Asia/Tokyo')
SETTINGS session_timezone = 'UTC';
SELECT NOT (d <= toDateTime('2020-01-01 00:00:00', 'Asia/Tokyo') OR d >= toDateTime('2020-01-02 00:00:00', 'Asia/Tokyo')) FROM t_date32
SETTINGS session_timezone = 'UTC';

-- 2011-12-30 was skipped in `Pacific/Apia`: it starts at the same instant as 2011-12-31.
CREATE TABLE t_date (d Date) ENGINE = Memory;
INSERT INTO t_date VALUES ('2011-12-30');

SELECT count() FROM t_date
WHERE NOT (d != toDateTime('2011-12-31 00:00:00', 'Pacific/Apia') OR d != toDate('2011-12-30'));
SELECT count() FROM t_date
WHERE d = toDateTime('2011-12-31 00:00:00', 'Pacific/Apia') AND d = toDate('2011-12-30');
SELECT NOT (d != toDateTime('2011-12-31 00:00:00', 'Pacific/Apia') OR d != toDate('2011-12-30')) FROM t_date;

-- A `DateTime` literal is an unsigned `Field`, a `Date` converted to a `DateTime` is a signed one.
CREATE TABLE t_datetime (x DateTime('UTC')) ENGINE = Memory;
INSERT INTO t_datetime VALUES ('2024-01-01 00:00:00'), ('2024-01-01 00:00:01');

SELECT count() FROM t_datetime
WHERE NOT (NOT (x != toDateTime('2024-01-01 00:00:00', 'UTC')) OR x != toDate('2024-01-01'));
SELECT count() FROM t_datetime WHERE x != toDateTime('2024-01-01 00:00:00', 'UTC') AND x = toDate('2024-01-01');
SELECT count() FROM t_datetime WHERE x != toDate('2024-01-01') AND x = toDateTime('2024-01-01 00:00:00', 'UTC');
SELECT count() FROM t_datetime WHERE x != toDateTime('2024-01-01 00:00:00', 'UTC') AND x = toDate32('2024-01-01');
SELECT count() FROM t_datetime WHERE x != toDateTime('2024-01-01 00:00:00', 'UTC') AND x >= toDate('2024-01-01');
SELECT count() FROM t_datetime WHERE x != toDate('2024-01-01') AND x <= toDateTime('2024-01-01 00:00:00', 'UTC');
SELECT NOT (NOT (x != toDateTime('2024-01-01 00:00:00', 'UTC')) OR x != toDate('2024-01-01')) FROM t_datetime ORDER BY x;

DROP TABLE t_date32;
DROP TABLE t_date;
DROP TABLE t_datetime;
