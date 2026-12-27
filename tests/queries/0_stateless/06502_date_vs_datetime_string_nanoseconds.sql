-- Comparing Date/Date32 with a String containing a date and time with more than six fractional digits:
-- the digits beyond microseconds must not be dropped, otherwise a timestamp just after midnight equals the date.

SET session_timezone = 'UTC';

SELECT 'Date';
SELECT toDate('2026-01-01') = '2026-01-01 00:00:00.000000001', toDate('2026-01-01') < '2026-01-01 00:00:00.000000001';
SELECT '2026-01-01 00:00:00.000000001' = toDate('2026-01-01'), '2026-01-01 00:00:00.000000001' > toDate('2026-01-01');
SELECT toDate('2026-01-01') = '2025-12-31 23:59:59.999999999', toDate('2026-01-01') > '2025-12-31 23:59:59.999999999';

SELECT 'Date32';
SELECT toDate32('2026-01-01') = '2026-01-01 00:00:00.000000001', toDate32('2026-01-01') < '2026-01-01 00:00:00.000000001';
SELECT '2026-01-01 00:00:00.000000001' = toDate32('2026-01-01'), '2026-01-01 00:00:00.000000001' > toDate32('2026-01-01');
SELECT toDate32('1950-06-15') = '1950-06-15 00:00:00.000000001', toDate32('1950-06-15') < '1950-06-15 00:00:00.000000001';

SELECT 'Non-constant date column';
SELECT materialize(toDate('2026-01-01')) = '2026-01-01 00:00:00.000000001', materialize(toDate('2026-01-01')) < '2026-01-01 00:00:00.000000001';
SELECT '2026-01-01 00:00:00.000000001' > materialize(toDate32('2026-01-01'));

DROP TABLE IF EXISTS t_date_nanoseconds;
CREATE TABLE t_date_nanoseconds (d Date) ENGINE = MergeTree ORDER BY d;
INSERT INTO t_date_nanoseconds VALUES ('2025-12-31'), ('2026-01-01'), ('2026-01-02');
SELECT count() FROM t_date_nanoseconds WHERE d = '2026-01-01 00:00:00.000000001';
SELECT count() FROM t_date_nanoseconds WHERE d < '2026-01-01 00:00:00.000000001';
SELECT count() FROM t_date_nanoseconds WHERE d > '2026-01-01 00:00:00.000000001';
DROP TABLE t_date_nanoseconds;

SELECT 'Trailing zeros do not limit the range';
SELECT toDate32('2290-01-01') = '2290-01-01 00:00:00.000000000', toDate32('2290-01-01') < '2290-01-01 00:00:00.000001';

-- Nanoseconds are not representable after 2262: an exception instead of silently dropping the digits.
SELECT toDate32('2290-01-01') < '2290-01-01 00:00:00.000000001'; -- { serverError DECIMAL_OVERFLOW }
