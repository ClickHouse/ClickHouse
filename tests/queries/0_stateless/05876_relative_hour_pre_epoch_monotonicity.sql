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

SELECT '-- 4. Date32 ORDER BY d (America/New_York)';
DROP TABLE IF EXISTS t_d32_119578;
CREATE TABLE t_d32_119578 (d Date32) ENGINE = MergeTree ORDER BY d SETTINGS index_granularity = 1;
INSERT INTO t_d32_119578 VALUES ('1969-12-30'), ('1969-12-31'), ('1970-01-01'), ('1970-01-02');
SELECT
    (SELECT count() FROM t_d32_119578 WHERE toRelativeHourNum(d, 'America/New_York') <= 5),
    (SELECT countIf(toRelativeHourNum(d, 'America/New_York') <= 5) FROM t_d32_119578);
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
