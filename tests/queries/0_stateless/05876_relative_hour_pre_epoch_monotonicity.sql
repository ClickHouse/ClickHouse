-- Regression test for https://github.com/ClickHouse/ClickHouse/issues/119578:
-- `toRelativeHourNum` is not monotonic across the Unix epoch in whole-hour time zones
-- (pre-epoch values are shifted by +24 hours). The values are kept for compatibility with existing
-- partition and sorting keys, but index analysis must not treat the function as monotonic
-- on a range that crosses the epoch, otherwise MergeTree pruning drops matching rows.

SET enable_extended_results_for_datetime_functions = 0;

SELECT '-- 1. Values are unchanged';
SELECT s, toRelativeHourNum(toDateTime64(s, 3, 'UTC'), 'UTC')
FROM (SELECT arrayJoin(['1969-12-31 20:00:00.000', '1969-12-31 23:00:00.000', '1969-12-31 23:59:59.999', '1970-01-01 00:00:00.000', '1970-01-01 01:00:00.000']) AS s)
ORDER BY s;

SELECT '-- 2. PARTITION BY toRelativeHourNum(d): range across the epoch and equality on a pre-epoch row';
DROP TABLE IF EXISTS t_part_119578;
CREATE TABLE t_part_119578 (d DateTime64(0, 'UTC')) ENGINE = MergeTree PARTITION BY toRelativeHourNum(d) ORDER BY d;
INSERT INTO t_part_119578 VALUES ('1969-12-31 21:00:00'), ('1969-12-31 22:00:00'), ('1969-12-31 23:00:00'), ('1970-01-01 02:00:00'), ('1970-01-05 00:00:00');
SELECT
    (SELECT count() FROM t_part_119578 WHERE d >= toDateTime64('1969-12-31 21:00:00', 0, 'UTC') AND d <= toDateTime64('1970-01-01 02:00:00', 0, 'UTC')),
    (SELECT count() FROM t_part_119578 WHERE d = toDateTime64('1969-12-31 23:00:00', 0, 'UTC')),
    (SELECT count() FROM t_part_119578 WHERE d < toDateTime64('1970-01-01 00:00:00', 0, 'UTC'));
DROP TABLE t_part_119578;

SELECT '-- 3. ORDER BY d, condition on toRelativeHourNum(d)';
DROP TABLE IF EXISTS t_pk_119578;
CREATE TABLE t_pk_119578 (d DateTime64(0, 'UTC')) ENGINE = MergeTree ORDER BY d SETTINGS index_granularity = 2;
INSERT INTO t_pk_119578 VALUES ('1969-12-31 20:00:00'), ('1969-12-31 21:00:00'), ('1969-12-31 23:00:00'), ('1970-01-01 01:30:00'), ('1970-01-01 05:00:00'), ('1970-01-01 07:00:00');
SELECT
    (SELECT count() FROM t_pk_119578 WHERE toRelativeHourNum(d) = 23),
    (SELECT count() FROM t_pk_119578 WHERE toRelativeHourNum(d) <= 1),
    (SELECT count() FROM t_pk_119578 WHERE toRelativeHourNum(d) >= 20);
DROP TABLE t_pk_119578;

SELECT '-- 4. Date32 ORDER BY d (America/New_York session time zone)';
DROP TABLE IF EXISTS t_d32_119578;
CREATE TABLE t_d32_119578 (d Date32) ENGINE = MergeTree ORDER BY d SETTINGS index_granularity = 1;
INSERT INTO t_d32_119578 VALUES ('1969-12-30'), ('1969-12-31'), ('1970-01-01'), ('1970-01-02');
SELECT
    (SELECT count() FROM t_d32_119578 WHERE toRelativeHourNum(d) = 10),
    (SELECT countIf(toRelativeHourNum(d) = 10) FROM t_d32_119578)
SETTINGS session_timezone = 'America/New_York';
DROP TABLE t_d32_119578;

SELECT '-- 5. ReplacingMergeTree ORDER BY toRelativeHourNum(d) keeps distinct pre-epoch keys';
DROP TABLE IF EXISTS t_rmt_119578;
CREATE TABLE t_rmt_119578 (d DateTime64(0, 'UTC'), v UInt64) ENGINE = ReplacingMergeTree(v) ORDER BY toRelativeHourNum(d);
INSERT INTO t_rmt_119578 VALUES ('1969-12-31 21:00:00', 1);
INSERT INTO t_rmt_119578 VALUES ('1969-12-31 22:00:00', 2);
OPTIMIZE TABLE t_rmt_119578 FINAL;
SELECT d, v FROM t_rmt_119578 ORDER BY d;
DROP TABLE t_rmt_119578;

SELECT '-- 6. DateTime ORDER BY toRelativeHourNum(d): unsigned timestamps never cross the epoch, so the key is used for unbounded ranges';
DROP TABLE IF EXISTS t_dt_119578;
CREATE TABLE t_dt_119578 (d DateTime('UTC')) ENGINE = MergeTree ORDER BY toRelativeHourNum(d) SETTINGS index_granularity = 1;
INSERT INTO t_dt_119578 VALUES ('2025-01-01 00:00:00'), ('2025-01-01 05:00:00'), ('2025-01-02 00:00:00');
SELECT
    (SELECT count() FROM t_dt_119578 WHERE d >= toDateTime('2025-01-01 05:00:00', 'UTC') SETTINGS force_primary_key = 1),
    (SELECT count() FROM t_dt_119578 WHERE d < toDateTime('2025-01-01 05:00:00', 'UTC') SETTINGS force_primary_key = 1);
DROP TABLE t_dt_119578;

SELECT '-- 7. Date ORDER BY toRelativeHourNum(d): the key is used for unbounded ranges after the epoch';
-- The key of a `Date` column is computed in the server time zone on INSERT, so the query must use it as well.
-- `Date` values do not decrease across the epoch in any time zone, so the result does not depend on it.
SET session_timezone = '';
DROP TABLE IF EXISTS t_date_119578;
CREATE TABLE t_date_119578 (d Date) ENGINE = MergeTree ORDER BY toRelativeHourNum(d) SETTINGS index_granularity = 1;
INSERT INTO t_date_119578 SELECT toDate('2025-01-01') + number FROM numbers(50);
SELECT
    (SELECT count() FROM t_date_119578 WHERE d >= toDate('2025-02-15') SETTINGS force_primary_key = 1),
    (SELECT count() FROM t_date_119578 WHERE d < toDate('2025-01-05') SETTINGS force_primary_key = 1);
DROP TABLE t_date_119578;

SELECT '-- 8. Fractional-hour offset (Asia/Kolkata): the same formula on both sides of the epoch, so the function is monotonic everywhere';
DROP TABLE IF EXISTS t_kolkata_119578;
CREATE TABLE t_kolkata_119578 (d DateTime64(3, 'Asia/Kolkata')) ENGINE = MergeTree ORDER BY toRelativeHourNum(d) SETTINGS index_granularity = 1;
INSERT INTO t_kolkata_119578 VALUES ('1969-12-31 20:00:00'), ('1970-01-01 10:00:00'), ('2025-01-01 00:00:00'), ('2025-01-01 05:00:00'), ('2025-01-02 00:00:00');
SELECT
    (SELECT count() FROM t_kolkata_119578 WHERE d >= toDateTime64('2025-01-01 05:00:00', 3, 'Asia/Kolkata') SETTINGS force_primary_key = 1),
    (SELECT count() FROM t_kolkata_119578 WHERE d < toDateTime64('1970-01-02 00:00:00', 3, 'Asia/Kolkata') SETTINGS force_primary_key = 1),
    (SELECT count() FROM t_kolkata_119578 WHERE d BETWEEN toDateTime64('1969-12-31 00:00:00', 3, 'Asia/Kolkata') AND toDateTime64('1970-01-01 12:00:00', 3, 'Asia/Kolkata') SETTINGS force_primary_key = 1);
DROP TABLE t_kolkata_119578;

SELECT '-- 9. Date32 in UTC, ORDER BY d: the values at the starts of days do not decrease across the epoch, so the granule across it is pruned';
SET session_timezone = 'UTC';
DROP TABLE IF EXISTS t_d32_utc_119578;
CREATE TABLE t_d32_utc_119578 (d Date32) ENGINE = MergeTree ORDER BY d SETTINGS index_granularity = 1;
INSERT INTO t_d32_utc_119578 VALUES ('1969-12-30'), ('1969-12-31'), ('1970-01-01'), ('1970-01-02');
SELECT toRelativeHourNum(d) FROM t_d32_utc_119578 ORDER BY d;
-- Only the two granules whose ranges contain the value are read.
SELECT count() FROM t_d32_utc_119578 WHERE toRelativeHourNum(d) = 24 SETTINGS max_rows_to_read = 2, enable_parallel_replicas = 0;
DROP TABLE t_d32_utc_119578;

SELECT '-- 10. Date in Europe/Berlin, ORDER BY d: the values at the starts of days do not decrease, so the granule across the epoch is pruned';
SET session_timezone = 'Europe/Berlin';
DROP TABLE IF EXISTS t_date_berlin_119578;
CREATE TABLE t_date_berlin_119578 (d Date) ENGINE = MergeTree ORDER BY d SETTINGS index_granularity = 1;
INSERT INTO t_date_berlin_119578 VALUES ('1970-01-01'), ('1970-01-02'), ('1970-01-03'), ('1970-01-04');
SELECT toRelativeHourNum(d) FROM t_date_berlin_119578 ORDER BY d;
-- Only the two granules whose ranges contain the value are read.
SELECT count() FROM t_date_berlin_119578 WHERE toRelativeHourNum(d) = 47 SETTINGS max_rows_to_read = 2, enable_parallel_replicas = 0;
DROP TABLE t_date_berlin_119578;

SELECT '-- 11. An explicit time zone argument of the key expression is used for its monotonicity';
SET session_timezone = 'UTC';
DROP TABLE IF EXISTS t_d32_ny_119578;
CREATE TABLE t_d32_ny_119578 (d Date32) ENGINE = MergeTree ORDER BY toRelativeHourNum(d, 'America/New_York') SETTINGS index_granularity = 1;
INSERT INTO t_d32_ny_119578 SELECT toDate32('1969-12-29') + number FROM numbers(6);
SELECT
    (SELECT count() FROM t_d32_ny_119578 WHERE d BETWEEN toDate32('1969-12-31') AND toDate32('1970-01-01')),
    (SELECT count() FROM t_d32_ny_119578 WHERE d <= toDate32('1970-01-01')),
    (SELECT count() FROM t_d32_ny_119578 WHERE d >= toDate32('1969-12-31'));
DROP TABLE t_d32_ny_119578;

DROP TABLE IF EXISTS t_dt64_kolkata_utc_119578;
CREATE TABLE t_dt64_kolkata_utc_119578 (d DateTime64(0, 'Asia/Kolkata')) ENGINE = MergeTree ORDER BY toRelativeHourNum(d, 'UTC') SETTINGS index_granularity = 1;
INSERT INTO t_dt64_kolkata_utc_119578 SELECT toDateTime64('1969-12-31 21:00:00', 0, 'UTC') + number * 3600 FROM numbers(6);
SELECT
    (SELECT count() FROM t_dt64_kolkata_utc_119578 WHERE d BETWEEN toDateTime64('1969-12-31 22:00:00', 0, 'UTC') AND toDateTime64('1970-01-01 01:00:00', 0, 'UTC')),
    (SELECT count() FROM t_dt64_kolkata_utc_119578 WHERE d <= toDateTime64('1970-01-01 00:00:00', 0, 'UTC')),
    (SELECT count() FROM t_dt64_kolkata_utc_119578 WHERE d >= toDateTime64('1969-12-31 23:00:00', 0, 'UTC'));
DROP TABLE t_dt64_kolkata_utc_119578;

SELECT '-- 12. Sorting by the key expression with an explicit time zone that differs from the time zone of the column';
DROP TABLE IF EXISTS t_sort_kolkata_utc_119578;
CREATE TABLE t_sort_kolkata_utc_119578 (d DateTime64(0, 'Asia/Kolkata')) ENGINE = MergeTree ORDER BY d;
INSERT INTO t_sort_kolkata_utc_119578 VALUES (toDateTime64('1969-12-31 23:00:00', 0, 'UTC')), (toDateTime64('1970-01-01 00:00:00', 0, 'UTC'));
SELECT toRelativeHourNum(d, 'UTC') AS h FROM t_sort_kolkata_utc_119578 ORDER BY h LIMIT 1;
SELECT toRelativeHourNum(d, 'UTC') AS h FROM t_sort_kolkata_utc_119578 ORDER BY h LIMIT 1 SETTINGS optimize_read_in_order = 0;
SELECT toRelativeHourNum(d, 'UTC') AS h FROM t_sort_kolkata_utc_119578 ORDER BY h DESC LIMIT 1;
DROP TABLE t_sort_kolkata_utc_119578;

SELECT '-- 13. A Nullable or LowCardinality constant time zone argument';
DROP TABLE IF EXISTS t_nullable_tz_119578;
CREATE TABLE t_nullable_tz_119578 (d DateTime('UTC')) ENGINE = MergeTree ORDER BY d SETTINGS index_granularity = 1;
INSERT INTO t_nullable_tz_119578 VALUES ('2025-01-01 00:00:00'), ('2026-01-01 00:00:00');
SELECT toYear(d, toNullable('UTC')) AS y FROM t_nullable_tz_119578 ORDER BY y LIMIT 1;
SELECT toYear(d, toNullable('UTC')) AS y FROM t_nullable_tz_119578 ORDER BY y DESC LIMIT 1;
SELECT toYear(d, toLowCardinality(toNullable('UTC'))) AS y FROM t_nullable_tz_119578 ORDER BY y LIMIT 1;
SELECT toStartOfDay(d, toNullable('UTC')) AS y FROM t_nullable_tz_119578 ORDER BY y LIMIT 1;
SELECT toYear(d, CAST(NULL, 'Nullable(String)')) AS y FROM t_nullable_tz_119578 ORDER BY y LIMIT 1;
SELECT count() FROM t_nullable_tz_119578 WHERE toYear(d, toNullable('UTC')) = 2025;
SELECT count() FROM t_nullable_tz_119578 WHERE toYear(d, CAST(NULL, 'Nullable(String)')) = 2025;
DROP TABLE t_nullable_tz_119578;
