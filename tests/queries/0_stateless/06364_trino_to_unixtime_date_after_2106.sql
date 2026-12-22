-- https://github.com/ClickHouse/ClickHouse/issues/144072
-- Trino `to_unixtime` of a `Date` after 2106-02-07 must not wrap through the 32-bit `DateTime`.

DROP TABLE IF EXISTS trino_to_unixtime_dates;
CREATE TABLE trino_to_unixtime_dates (id UInt8, v Variant(Date, String), d Dynamic) ENGINE = Memory;
INSERT INTO trino_to_unixtime_dates VALUES (1, toDate('2024-01-01'), toDate('2149-06-06')), (2, toDate('2149-06-06'), toDateTime64('2024-01-01 00:01:30.5', 3, 'UTC'));
INSERT INTO trino_to_unixtime_dates VALUES (3, '03/04/2024 12:00:00', 'Wed, 03 Apr 2024 12:00:00 GMT');

SET enable_trino_dialect = 1;
SET dialect = 'trino';
SET session_timezone = 'UTC';

SELECT to_unixtime(DATE '2149-06-06'), to_unixtime(DATE '2106-02-08'), to_unixtime(DATE '2024-01-01');
SELECT to_unixtime(x) FROM (SELECT DATE '2149-06-06' AS x UNION ALL SELECT DATE '1970-01-01' AS x) ORDER BY x;
SELECT to_unixtime(toNullable(DATE '2149-06-06'));
SELECT to_unixtime(TIMESTAMP '2024-01-01 00:01:30.5'), to_unixtime(toDateTime('2106-02-07 06:28:15'));
SELECT to_unixtime(v), to_unixtime(d) FROM trino_to_unixtime_dates ORDER BY id;

-- Strings keep the `addSeconds` parse whatever `cast_string_to_date_time_mode` is.
SET cast_string_to_date_time_mode = 'best_effort_us';
SELECT to_unixtime(v), to_unixtime(d) FROM trino_to_unixtime_dates WHERE id = 3;
SET cast_string_to_date_time_mode = 'basic';
SELECT to_unixtime(v), to_unixtime(d) FROM trino_to_unixtime_dates WHERE id = 3;

SET session_timezone = 'Asia/Tokyo';
SELECT to_unixtime(DATE '2149-06-06');

SET dialect = 'clickhouse';
DROP TABLE trino_to_unixtime_dates;
