-- A `Date32` later than the greatest `DateTime64(9)` must not compare equal to it.
SET session_timezone = 'UTC';

SELECT toDate32('2290-01-01') = toDateTime64('2262-04-11 23:47:16.854775807', 9), toDate32('2290-01-01') > toDateTime64('2262-04-11 23:47:16.854775807', 9);
SELECT materialize(toDate32('2290-01-01')) = toDateTime64('2262-04-11 23:47:16.854775807', 9), materialize(toDate32('2290-01-01')) > toDateTime64('2262-04-11 23:47:16.854775807', 9);
SELECT materialize(toDate32('2290-01-01')) < materialize(toDateTime64('2262-04-11 23:47:16.854775807', 9)), materialize(toDate32('2290-01-01')) != materialize(toDateTime64('2262-04-11 23:47:16.854775807', 9));
SELECT toDateTime64('2262-04-11 23:47:16.854775807', 9) = toDate32('2290-01-01'), toDateTime64('2262-04-11 23:47:16.854775807', 9) < toDate32('2290-01-01'), toDateTime64('2262-04-11 23:47:16.854775807', 9) >= toDate32('2290-01-01');
SELECT toDate32('2262-04-12') > toDateTime64('2262-04-11 23:47:16.854775807', 9), toDate32('2262-04-11') < toDateTime64('2262-04-11 23:47:16.854775807', 9);

-- Values inside the range of the `DateTime64` and other time zones.
SELECT toDate32('2020-01-01') = toDateTime64('2020-01-01 00:00:00', 9), toDate32('2020-01-01') < toDateTime64('2020-01-01 00:00:00.000000001', 9);
SELECT toDate32('1900-01-01') = toDateTime64('1900-01-01 00:00:00', 9), toDate32('1900-01-02') > toDateTime64('1900-01-01 23:59:59.999999999', 9);
SELECT toDate32('2020-01-01') = toDateTime64('2020-01-01 00:00:00', 9, 'Asia/Tokyo'), toDate32('2020-01-01') = toDateTime64('2020-01-01 00:00:00', 3, 'America/New_York');

DROP TABLE IF EXISTS t_date32_datetime64;
CREATE TABLE t_date32_datetime64 (d Date32, t DateTime64(9, 'UTC')) ENGINE = Memory;
INSERT INTO t_date32_datetime64 VALUES ('2290-01-01', '2262-04-11 23:47:16.854775807'), ('2262-04-11', '2262-04-11 23:47:16.854775807'), ('2020-01-01', '2020-01-01 00:00:00');
SELECT d, d = t, d < t, d > t FROM t_date32_datetime64 ORDER BY d;
DROP TABLE t_date32_datetime64;

-- The analysis of the primary key must agree with the comparison.
DROP TABLE IF EXISTS t_date32_key;
CREATE TABLE t_date32_key (d Date32) ENGINE = MergeTree ORDER BY d SETTINGS index_granularity = 1;
INSERT INTO t_date32_key VALUES ('2020-01-01'), ('2021-01-01'), ('2262-04-11'), ('2290-01-01');
SELECT d FROM t_date32_key WHERE d > toDateTime64('2262-04-11 23:47:16.854775807', 9) ORDER BY d;
SELECT d FROM t_date32_key WHERE d >= toDateTime64('2262-04-11 00:00:00', 9) ORDER BY d;
SELECT count() FROM t_date32_key WHERE d = toDateTime64('2262-04-11 23:47:16.854775807', 9);
SELECT d FROM t_date32_key WHERE d < toDateTime64('2020-06-01 00:00:00', 9) ORDER BY d;
DROP TABLE t_date32_key;
