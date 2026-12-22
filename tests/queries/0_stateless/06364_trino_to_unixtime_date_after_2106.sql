-- https://github.com/ClickHouse/ClickHouse/issues/144072
-- Trino `to_unixtime` of a `Date` after 2106-02-07 must not wrap through the 32-bit `DateTime`.

SET enable_trino_dialect = 1;
SET dialect = 'trino';
SET session_timezone = 'UTC';

SELECT to_unixtime(DATE '2149-06-06'), to_unixtime(DATE '2106-02-08'), to_unixtime(DATE '2024-01-01');
SELECT to_unixtime(x) FROM (SELECT DATE '2149-06-06' AS x UNION ALL SELECT DATE '1970-01-01' AS x) ORDER BY x;
SELECT to_unixtime(TIMESTAMP '2024-01-01 00:01:30.5'), to_unixtime(toDateTime('2106-02-07 06:28:15'));

SET session_timezone = 'Asia/Tokyo';
SELECT to_unixtime(DATE '1970-01-01'), to_unixtime(DATE '2149-06-06');
