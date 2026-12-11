-- `bin` of a datetime by a constant size reads a `DateTime` column as it is, without a conversion to `DateTime64`,
-- and a block whose least and greatest values fit into the range of the result is calculated without checks.
-- The result has to be the same as the general calculation, which is taken when the size is not a constant,
-- and for whole seconds the same as `toStartOfInterval`.

SET allow_suspicious_low_cardinality_types = 1;

DROP TABLE IF EXISTS t_kql_bin_datetime;
CREATE TABLE t_kql_bin_datetime
(
    id UInt32,
    dt DateTime('UTC'),
    dt_tz DateTime('Asia/Kolkata'),
    dt_null Nullable(DateTime('UTC')),
    dt_lc LowCardinality(DateTime('UTC')),
    t3 DateTime64(3, 'UTC'),
    t3_null Nullable(DateTime64(3, 'UTC'))
) ENGINE = MergeTree ORDER BY id;

-- All the range of `DateTime`, and `DateTime64` from the year 1900 to the year 2248.
INSERT INTO t_kql_bin_datetime
SELECT
    number,
    toDateTime(s, 'UTC'),
    toDateTime(s, 'Asia/Kolkata'),
    if(number % 5 = 0, NULL, toDateTime(s, 'UTC')),
    toDateTime(s % 1000, 'UTC'),
    fromUnixTimestamp64Milli(ms, 'UTC'),
    if(number % 3 = 0, NULL, fromUnixTimestamp64Milli(ms, 'UTC'))
FROM
(
    SELECT number, sipHash64(number, 1) % 4294967296 AS s, toInt64(sipHash64(number, 2) % 11000000000000) - 2200000000000 AS ms
    FROM numbers(20000)
);

SELECT '-- the types';
SELECT
    toTypeName(kqlBin(dt, toIntervalMinute(1))),
    toTypeName(kqlBin(dt_tz, toIntervalMinute(1))),
    toTypeName(kqlBin(dt_null, toIntervalMinute(1))),
    toTypeName(kqlBin(dt_lc, toIntervalMinute(1))),
    toTypeName(kqlBin(t3, toIntervalMinute(1)))
FROM t_kql_bin_datetime LIMIT 1;

SELECT '-- rows that differ from the general calculation, by the size of the bin';
DROP VIEW IF EXISTS v_kql_bin_datetime_differences;
CREATE VIEW v_kql_bin_datetime_differences AS
SELECT
    sum(NOT (kqlBin(dt, toIntervalNanosecond({size:Int64})) <=> kqlBin(dt, materialize(toIntervalNanosecond({size:Int64}))))) AS d,
    sum(NOT (kqlBin(dt_tz, toIntervalNanosecond({size:Int64})) <=> kqlBin(dt_tz, materialize(toIntervalNanosecond({size:Int64}))))) AS d_tz,
    sum(NOT (kqlBin(dt_null, toIntervalNanosecond({size:Int64})) <=> kqlBin(dt_null, materialize(toIntervalNanosecond({size:Int64}))))) AS d_null,
    sum(NOT (kqlBin(dt_lc, toIntervalNanosecond({size:Int64})) <=> kqlBin(dt_lc, materialize(toIntervalNanosecond({size:Int64}))))) AS d_lc,
    sum(NOT (kqlBin(t3, toIntervalNanosecond({size:Int64})) <=> kqlBin(t3, materialize(toIntervalNanosecond({size:Int64}))))) AS d3,
    sum(NOT (kqlBin(t3_null, toIntervalNanosecond({size:Int64})) <=> kqlBin(t3_null, materialize(toIntervalNanosecond({size:Int64}))))) AS d3_null,
    countIf(kqlBin(dt_null, toIntervalNanosecond({size:Int64})) IS NULL) AS nulls,
    countIf(kqlBin(t3_null, toIntervalNanosecond({size:Int64})) IS NULL) AS nulls3,
    uniqExact(kqlBin(dt, toIntervalNanosecond({size:Int64}))) > 1 AS many_bins
FROM t_kql_bin_datetime;

SELECT '1 tick', * FROM v_kql_bin_datetime_differences(size = 100);
SELECT '1.5 ticks', * FROM v_kql_bin_datetime_differences(size = 150);
SELECT '1 second', * FROM v_kql_bin_datetime_differences(size = 1000000000);
SELECT '1.5 seconds', * FROM v_kql_bin_datetime_differences(size = 1500000000);
SELECT '37 seconds', * FROM v_kql_bin_datetime_differences(size = 37000000000);
SELECT '1 minute', * FROM v_kql_bin_datetime_differences(size = 60000000000);
SELECT '1 day', * FROM v_kql_bin_datetime_differences(size = 86400000000000);
SELECT '100 years', * FROM v_kql_bin_datetime_differences(size = 3153600000000000000);
SELECT 'zero', * FROM v_kql_bin_datetime_differences(size = 0);
SELECT 'negative', * FROM v_kql_bin_datetime_differences(size = -60000000000);
DROP VIEW v_kql_bin_datetime_differences;

SELECT '-- rows that differ from toStartOfInterval';
SELECT
    sum(NOT (kqlBin(dt, toIntervalSecond(1)) <=> toDateTime64(dt, 7, 'UTC'))),
    sum(NOT (kqlBin(dt, toIntervalMinute(1)) <=> toDateTime64(toStartOfInterval(dt, toIntervalMinute(1)), 7, 'UTC'))),
    sum(NOT (kqlBin(dt, toIntervalMinute(15)) <=> toDateTime64(toStartOfInterval(dt, toIntervalMinute(15)), 7, 'UTC'))),
    sum(NOT (kqlBin(dt, toIntervalHour(1)) <=> toDateTime64(toStartOfInterval(dt, toIntervalHour(1)), 7, 'UTC'))),
    sum(NOT (kqlBin(dt, toIntervalDay(1)) <=> toDateTime64(toStartOfDay(dt), 7, 'UTC'))),
    sum(NOT (kqlBin(dt_null, toIntervalHour(1)) <=> toDateTime64(toStartOfInterval(dt_null, toIntervalHour(1)), 7, 'UTC'))),
    sum(NOT (kqlBin(t3, toIntervalMinute(1)) <=> toDateTime64(toStartOfInterval(t3, toIntervalMinute(1)), 7, 'UTC')))
FROM t_kql_bin_datetime;

SELECT '-- the same instant in another time zone';
SELECT sum(NOT (toUnixTimestamp64Micro(assumeNotNull(kqlBin(dt_tz, toIntervalHour(1)))) = toUnixTimestamp64Micro(assumeNotNull(kqlBin(dt, toIntervalHour(1)))))), any(timezoneOf(assumeNotNull(kqlBin(dt_tz, toIntervalHour(1)))))
FROM t_kql_bin_datetime;

SELECT '-- the first and the last second of a DateTime, a constant, an empty block';
SELECT kqlBin(t, toIntervalMinute(1)) FROM (SELECT arrayJoin([toDateTime(0, 'UTC'), toDateTime(59, 'UTC'), toDateTime(60, 'UTC'), toDateTime(4294967295, 'UTC')]) AS t);
SELECT kqlBin(toDateTime('2026-08-01 12:34:56', 'UTC'), toIntervalHour(1)) AS b, toTypeName(b);
SELECT count() FROM (SELECT kqlBin(dt, toIntervalHour(1)) AS b FROM t_kql_bin_datetime WHERE id > 1000000);

SELECT '-- bin_at of a DateTime64 column, a fixed point before, inside and after the values';
SELECT
    sum(NOT (kqlBinAt(t3, toIntervalHour(1), toDateTime64('1850-06-07 08:09:10.123', 3, 'UTC')) <=> kqlBinAt(t3, materialize(toIntervalHour(1)), toDateTime64('1850-06-07 08:09:10.123', 3, 'UTC')))),
    sum(NOT (kqlBinAt(t3, toIntervalDay(1), toDateTime64('2020-02-29 06:00:00', 3, 'UTC')) <=> kqlBinAt(t3, materialize(toIntervalDay(1)), toDateTime64('2020-02-29 06:00:00', 3, 'UTC')))),
    sum(NOT (kqlBinAt(t3_null, toIntervalMinute(7), toDateTime64('2299-12-31 23:59:59.999', 3, 'UTC')) <=> kqlBinAt(t3_null, materialize(toIntervalMinute(7)), toDateTime64('2299-12-31 23:59:59.999', 3, 'UTC')))),
    sum(NOT (kqlBinAt(dt, toIntervalMinute(7), toDateTime64('2020-02-29 06:00:00', 3, 'UTC')) <=> kqlBinAt(dt, materialize(toIntervalMinute(7)), toDateTime64('2020-02-29 06:00:00', 3, 'UTC'))))
FROM t_kql_bin_datetime;

-- One row of a block is outside of what 64-bit ticks can hold: every row of the block is then calculated with the
-- checks, and the result is the same as when the blocks have one row each.
SELECT '-- a block with a value whose calculation does not fit into 64 bits';
SELECT sum(NOT (b <=> g)), count(), countIf(b IS NULL)
FROM
(
    SELECT
        kqlBinAt(t, toIntervalHour(1), fromUnixTimestamp64Nano(toInt64(9223372036854775807), 'UTC')) AS b,
        kqlBinAt(t, materialize(toIntervalHour(1)), fromUnixTimestamp64Nano(toInt64(9223372036854775807), 'UTC')) AS g
    FROM
    (
        SELECT fromUnixTimestamp64Nano(if(number = 5000, toInt64(-9223372036854775808), toInt64(number) * 1000000007), 'UTC') AS t
        FROM numbers(10000)
    )
)
SETTINGS date_time_overflow_behavior = 'ignore';

SELECT '-- in the Kusto dialect';
SET enable_kusto_dialect = 1;
SET dialect = 'kusto';
t_kql_bin_datetime | summarize c = count() by b = bin(dt, 1d) | summarize bins = count(), total = sum(c), first = min(b), last = max(b);
t_kql_bin_datetime | where id < 3 | project id, dt, b = bin(dt, 1m), n = bin(dt_null, 1h), l = bin(dt_lc, 1m) | sort by id asc;
SET dialect = 'clickhouse';

DROP TABLE t_kql_bin_datetime;
