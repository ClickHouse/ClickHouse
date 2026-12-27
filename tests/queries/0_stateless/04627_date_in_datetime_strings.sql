-- Using strings containing a date and time as elements of an `IN` set for a `Date`/`Date32` column.
-- A follow-up to https://github.com/ClickHouse/ClickHouse/pull/111000 which fixed comparison operators.

-- The time zone is pinned because the test framework randomizes `session_timezone`,
-- and some time zones have DST transitions at midnight.
SET session_timezone = 'UTC';

SELECT 'Date IN strings with a date and time';
SELECT toDate('2026-01-01') IN ('2026-01-01 00:00:00');
SELECT toDate('2026-01-01') IN ('2026-01-01 12:00:00');
SELECT toDate('2026-01-01') IN ('2026-01-02 00:00:00');
SELECT toDate('2026-01-01') IN '2026-01-01 00:00:00';
SELECT toDate('2026-01-01') NOT IN ('2026-01-01 00:00:00');
SELECT toDate('2026-01-01') NOT IN ('2026-01-01 12:00:00');

SELECT 'Fractional seconds';
SELECT toDate('2026-01-01') IN ('2026-01-01 00:00:00.000');
SELECT toDate('2026-01-01') IN ('2026-01-01 00:00:00.500');

SELECT 'Date32';
SELECT toDate32('2026-01-01') IN ('2026-01-01 00:00:00');
SELECT toDate32('2026-01-01') IN ('2026-01-01 12:00:00');
SELECT toDate32('1950-06-15') IN ('1950-06-15 00:00:00');
SELECT toDate32('1950-06-15') IN ('1950-06-15 12:00:00');
SELECT toDate32('1950-06-15') NOT IN ('1950-06-15 00:00:00');

SELECT 'Date32 outside the lookup table and at both ends of its range';
SELECT toDate32('1899-12-31') IN ('1899-12-31 00:00:00');
SELECT toDate32('0000-01-01') IN ('0000-01-01 00:00:00');
SELECT toDate32('9999-12-31') IN ('9999-12-31 00:00:00');
SELECT toDate32('9999-12-31') NOT IN ('9999-12-31 00:00:00');
SELECT toDate32('1970-01-01') IN ('0000-01-01 00:00:00');

SELECT 'T between the date and the time';
SELECT toDate('2026-01-01') IN ('2026-01-01T00:00:00');

SELECT 'Dates out of the range of the column type never match';
SELECT toDate('2026-01-01') IN ('1950-06-15 00:00:00');

SELECT 'Mixed lists';
SELECT toDate('2026-01-01') IN ('2026-01-01 00:00:00', '2025-05-05');
SELECT toDate('2026-01-01') IN ('2026-01-01 12:00:00', '2026-01-01');
SELECT toDate('2026-01-01') IN ('2026-01-01 12:00:00', '2025-05-05');
SELECT toDate('2026-01-01') IN ('2026-01-02 00:00:00', toDate('2026-01-01'));

SELECT 'Non-constant date column';
SELECT materialize(toDate('2026-01-01')) IN ('2026-01-01 00:00:00');
SELECT materialize(toDate('2026-01-01')) IN ('2026-01-01 12:00:00');
SELECT materialize(toDate32('2026-01-01')) IN ('2026-01-01 00:00:00');

SELECT 'Nullable';
SELECT toNullable(toDate('2026-01-01')) IN ('2026-01-01 00:00:00');
SELECT toNullable(toDate('2026-01-01')) IN ('2026-01-01 12:00:00');

SELECT 'Strings without a time still work';
SELECT toDate('2026-01-01') IN ('2026-01-01');
SELECT toDate('2026-01-01') IN ('2026-01-02');

SELECT 'Filtering by a Date key column';
DROP TABLE IF EXISTS t_date_in_datetime_strings;
CREATE TABLE t_date_in_datetime_strings (d Date) ENGINE = MergeTree ORDER BY d;
INSERT INTO t_date_in_datetime_strings VALUES ('2025-12-31'), ('2026-01-01'), ('2026-01-02');
SELECT count() FROM t_date_in_datetime_strings WHERE d IN ('2026-01-01 00:00:00');
SELECT count() FROM t_date_in_datetime_strings WHERE d IN ('2026-01-01 12:00:00');
SELECT count() FROM t_date_in_datetime_strings WHERE d IN ('2026-01-01 00:00:00', '2026-01-02 00:00:00');
SELECT count() FROM t_date_in_datetime_strings WHERE d NOT IN ('2026-01-01 00:00:00');
DROP TABLE t_date_in_datetime_strings;

SELECT 'Filtering by a Date32 key column at the ends of its range';
DROP TABLE IF EXISTS t_date32_in_datetime_strings;
CREATE TABLE t_date32_in_datetime_strings (d Date32) ENGINE = MergeTree ORDER BY d;
INSERT INTO t_date32_in_datetime_strings VALUES ('0000-01-01'), ('1899-12-31'), ('2026-01-01'), ('9999-12-31');
SELECT d FROM t_date32_in_datetime_strings WHERE d IN ('0000-01-01 00:00:00', '1899-12-31 00:00:00', '9999-12-31 00:00:00') ORDER BY d;
SELECT count() FROM t_date32_in_datetime_strings WHERE d NOT IN ('0000-01-01 00:00:00', '9999-12-31 00:00:00');
DROP TABLE t_date32_in_datetime_strings;

SELECT 'The same dates as the comparison with DateTime64, in a time zone with a positive offset at the Unix epoch';
SELECT toDate('1970-01-01') IN ('1970-01-02 00:00:00') SETTINGS session_timezone = 'Asia/Tokyo';
SELECT toDate('1970-01-01') = toDateTime64('1970-01-02 00:00:00', 6) SETTINGS session_timezone = 'Asia/Tokyo';
SELECT toDate('1970-01-01') IN ('1970-01-01 00:00:00') SETTINGS session_timezone = 'Asia/Tokyo';
SELECT toDate('1970-01-01') = toDateTime64('1970-01-01 00:00:00', 6) SETTINGS session_timezone = 'Asia/Tokyo';

SELECT 'A skipped day starts at the same time as the next day';
SELECT toDate('2011-12-30') IN ('2011-12-31 00:00:00') SETTINGS session_timezone = 'Pacific/Apia';
SELECT toDate('2011-12-31') IN ('2011-12-31 00:00:00') SETTINGS session_timezone = 'Pacific/Apia';
SELECT toDate('2011-12-30') = toDateTime64('2011-12-31 00:00:00', 6) SETTINGS session_timezone = 'Pacific/Apia';
SELECT (toDate('2011-12-30'), 1) IN (('2011-12-31 00:00:00', 1)) SETTINGS session_timezone = 'Pacific/Apia';
SELECT (toDate('2011-12-31'), 1) IN (('2011-12-31 00:00:00', 1)) SETTINGS session_timezone = 'Pacific/Apia';
SELECT toNullable((toDate('2011-12-30'), 1)) IN (('2011-12-31 00:00:00', 1)) SETTINGS session_timezone = 'Pacific/Apia';

SELECT 'Invalid strings still throw';
SELECT toDate('1970-01-01') IN (''); -- { serverError CANNOT_PARSE_DATE }
SELECT toDate32('1970-01-01') IN (''); -- { serverError CANNOT_PARSE_DATE }
SELECT toDate('1970-01-01') IN ('2026-01-01 00:00:00', ''); -- { serverError CANNOT_PARSE_DATE }
SELECT toDate('2026-01-01') IN ('2026-02-30 00:00:00'); -- { serverError TYPE_MISMATCH }
SELECT toDate('2026-01-01') IN ('2026-01-01 24:00:00'); -- { serverError TYPE_MISMATCH }
SELECT toDate('2026-01-01') IN ('garbage'); -- { serverError CANNOT_PARSE_DATE }
SELECT toDate32('2026-01-01') IN ('garbage'); -- { serverError CANNOT_PARSE_DATE }
SELECT toDate('2026-01-01') IN ('2026-01-01 12:00:00 garbage'); -- { serverError TYPE_MISMATCH }
SELECT toDate('2026-01-01') IN ('2026-01-01 00:00:00', 'garbage'); -- { serverError CANNOT_PARSE_DATE }

SELECT 'The number of combinations of the values of tuple elements overflows';
WITH toDate('1970-01-01') AS d, (d, d, d, d, d, d, d, d) AS ds, '1970-01-02 00:00:00' AS s, (s, s, s, s, s, s, s, s) AS ss
SELECT tupleConcat(ds, ds, ds, ds, ds, ds, ds, ds) IN (tupleConcat(ss, ss, ss, ss, ss, ss, ss, ss)) SETTINGS session_timezone = 'Asia/Tokyo'; -- { serverError INCORRECT_ELEMENT_OF_SET }
WITH toDate('1970-01-01') AS d, (d, d, d, d, d, d, d, d) AS ds, '1970-01-02 00:00:00' AS s, (s, s, s, s, s, s, s, s) AS ss
SELECT toNullable(tupleConcat(ds, ds, ds, ds, ds, ds, ds, ds)) IN (tupleConcat(ss, ss, ss, ss, ss, ss, ss, ss)) SETTINGS session_timezone = 'Asia/Tokyo'; -- { serverError INCORRECT_ELEMENT_OF_SET }
WITH toDate('1970-01-01') AS d, '1970-01-02 00:00:00' AS s
SELECT (d, d, d) IN ((s, s, s)) SETTINGS session_timezone = 'Asia/Tokyo';
