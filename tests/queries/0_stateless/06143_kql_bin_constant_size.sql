-- `bin` and `bin_at` of a datetime by a constant size are calculated in 64-bit ticks of the result.
-- The result has to be the same as the general calculation in 128-bit nanoseconds,
-- which is taken when the size is not a constant.

DROP TABLE IF EXISTS t_kql_bin_values;
CREATE TABLE t_kql_bin_values
(
    id UInt32,
    t0 DateTime64(0, 'UTC'),
    t3 DateTime64(3, 'UTC'),
    t7 DateTime64(7, 'UTC'),
    t9 DateTime64(9, 'UTC'),
    n7 Nullable(DateTime64(7, 'UTC')),
    dt DateTime('UTC')
) ENGINE = MergeTree ORDER BY id;

-- Seconds from the year 1900 to the year 2248, with a fraction.
INSERT INTO t_kql_bin_values
SELECT
    number,
    CAST(fromUnixTimestamp64Milli(s * 1000, 'UTC') AS DateTime64(0, 'UTC')),
    fromUnixTimestamp64Milli(intDiv(ns, 1000000), 'UTC'),
    CAST(fromUnixTimestamp64Nano(ns, 'UTC') AS DateTime64(7, 'UTC')),
    fromUnixTimestamp64Nano(ns, 'UTC'),
    if(number % 7 = 0, NULL, CAST(fromUnixTimestamp64Nano(ns, 'UTC') AS DateTime64(7, 'UTC'))),
    toDateTime(sipHash64(number, 3) % 4294967296, 'UTC')
FROM
(
    SELECT number, toInt64(sipHash64(number, 1) % 11000000000) - 2200000000 AS s, s * 1000000000 + toInt64(sipHash64(number, 2) % 1000000000) AS ns
    FROM numbers(20000)
);

SELECT '-- rows that differ from the general calculation, by the size of the bin';
SELECT
    name,
    sum(NOT (kqlBin(t0, size) <=> kqlBin(t0, materialize(size)))) AS d0,
    sum(NOT (kqlBin(t3, size) <=> kqlBin(t3, materialize(size)))) AS d3,
    sum(NOT (kqlBin(t7, size) <=> kqlBin(t7, materialize(size)))) AS d7,
    sum(NOT (kqlBin(t9, size) <=> kqlBin(t9, materialize(size)))) AS d9,
    sum(NOT (kqlBin(n7, size) <=> kqlBin(n7, materialize(size)))) AS dn,
    sum(NOT (kqlBin(dt, size) <=> kqlBin(dt, materialize(size)))) AS ddt,
    countIf(kqlBin(n7, size) IS NULL) AS nulls,
    uniqExact(kqlBin(t7, size)) > 1 AS many_bins
FROM t_kql_bin_values
ARRAY JOIN
    [toIntervalNanosecond(60000000000), toIntervalNanosecond(3600000000000), toIntervalNanosecond(86400000000000), toIntervalNanosecond(604800000000000),
     toIntervalNanosecond(1000000000), toIntervalNanosecond(37000000000), toIntervalNanosecond(1500000000), toIntervalNanosecond(1000000),
     toIntervalNanosecond(100), toIntervalNanosecond(1), toIntervalNanosecond(150), toIntervalNanosecond(3153600000000000000),
     toIntervalNanosecond(0), toIntervalNanosecond(-60000000000)] AS size,
    ['1 minute', '1 hour', '1 day', '1 week', '1 second', '37 seconds', '1.5 seconds', '1 millisecond',
     '1 tick', '1 nanosecond', '1.5 ticks', '100 years', 'zero', 'negative'] AS name
GROUP BY name
ORDER BY min(abs(toInt64(size))), name;

SELECT '-- the same with the other kinds of intervals';
SELECT
    sum(NOT (kqlBin(t7, toIntervalMinute(5)) <=> kqlBin(t7, materialize(toIntervalMinute(5))))),
    sum(NOT (kqlBin(t3, toIntervalHour(6)) <=> kqlBin(t3, materialize(toIntervalHour(6))))),
    sum(NOT (kqlBin(t9, toIntervalDay(3)) <=> kqlBin(t9, materialize(toIntervalDay(3))))),
    sum(NOT (kqlBin(dt, toIntervalWeek(2)) <=> kqlBin(dt, materialize(toIntervalWeek(2))))),
    sum(NOT (kqlBin(t0, toIntervalMillisecond(250)) <=> kqlBin(t0, materialize(toIntervalMillisecond(250))))),
    sum(NOT (kqlBin(t7, toIntervalMicrosecond(7)) <=> kqlBin(t7, materialize(toIntervalMicrosecond(7)))))
FROM t_kql_bin_values;

SELECT '-- bin_at: a fixed point before, inside and after the values, with a fraction';
SELECT
    sum(NOT (kqlBinAt(t7, toIntervalHour(1), toDateTime64('1850-06-07 08:09:10.1234567', 7, 'UTC')) <=> kqlBinAt(t7, materialize(toIntervalHour(1)), toDateTime64('1850-06-07 08:09:10.1234567', 7, 'UTC')))),
    sum(NOT (kqlBinAt(t7, toIntervalDay(1), toDateTime64('2020-02-29 06:00:00', 7, 'UTC')) <=> kqlBinAt(t7, materialize(toIntervalDay(1)), toDateTime64('2020-02-29 06:00:00', 7, 'UTC')))),
    sum(NOT (kqlBinAt(t3, toIntervalMinute(7), toDateTime64('2299-12-31 23:59:59.999', 3, 'UTC')) <=> kqlBinAt(t3, materialize(toIntervalMinute(7)), toDateTime64('2299-12-31 23:59:59.999', 3, 'UTC')))),
    sum(NOT (kqlBinAt(t9, toIntervalSecond(90), toDateTime64('2001-01-01 00:00:00.000000001', 9, 'UTC')) <=> kqlBinAt(t9, materialize(toIntervalSecond(90)), toDateTime64('2001-01-01 00:00:00.000000001', 9, 'UTC')))),
    sum(NOT (kqlBinAt(t0, toIntervalHour(1), toDateTime64('2020-02-29 06:00:00.5', 3, 'UTC')) <=> kqlBinAt(t0, materialize(toIntervalHour(1)), toDateTime64('2020-02-29 06:00:00.5', 3, 'UTC')))),
    sum(NOT (kqlBinAt(n7, toIntervalWeek(1), toDateTime64('1970-01-01 00:00:00', 0, 'UTC')) <=> kqlBinAt(n7, materialize(toIntervalWeek(1)), toDateTime64('1970-01-01 00:00:00', 0, 'UTC'))))
FROM t_kql_bin_values;

SELECT '-- values before the epoch are rounded down, the type and the scale of the result';
SELECT kqlBin(t, toIntervalMinute(1)) AS b, toTypeName(b)
FROM (SELECT arrayJoin([toDateTime64('1969-12-31 23:59:30.5', 3, 'UTC'), toDateTime64('1970-01-01 00:00:00', 3, 'UTC'), toDateTime64('1970-01-01 00:00:59.999', 3, 'UTC'), toDateTime64('1900-01-01 00:00:00.001', 3, 'UTC')]) AS t);
SELECT kqlBin(t, toIntervalNanosecond(100)) AS b, toTypeName(b)
FROM (SELECT arrayJoin([toDateTime64('1969-12-31 23:59:59.999999999', 9, 'UTC'), toDateTime64('2026-08-01 12:34:56.123456789', 9, 'UTC')]) AS t);

SELECT '-- a bin below the range of the type, and a calculation that does not fit into 64 bits';
SELECT kqlBinAt(materialize(toDateTime64(toDecimal64('-62167219200.0000000', 7), 7, 'UTC')), toIntervalNanosecond(200), toDateTime64(toDecimal64('-62167219199.9999999', 7), 7, 'UTC'))
SETTINGS date_time_overflow_behavior = 'throw'; -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT kqlBinAt(materialize(toDateTime64(toDecimal64('-62167219200.0000000', 7), 7, 'UTC')), toIntervalNanosecond(200), toDateTime64(toDecimal64('-62167219199.9999999', 7), 7, 'UTC'))
SETTINGS date_time_overflow_behavior = 'saturate';
SELECT
    sum(NOT (kqlBin(t, toIntervalNanosecond(3153600000000000000)) <=> kqlBin(t, materialize(toIntervalNanosecond(3153600000000000000))))),
    sum(NOT (kqlBinAt(t, toIntervalHour(1), fromUnixTimestamp64Nano(toInt64(9223372036854775807), 'UTC')) <=> kqlBinAt(t, materialize(toIntervalHour(1)), fromUnixTimestamp64Nano(toInt64(9223372036854775807), 'UTC')))),
    sum(NOT (kqlBinAt(t, toIntervalDay(7), fromUnixTimestamp64Nano(toInt64(-9223372036854775808), 'UTC')) <=> kqlBinAt(t, materialize(toIntervalDay(7)), fromUnixTimestamp64Nano(toInt64(-9223372036854775808), 'UTC')))),
    count()
FROM
(
    SELECT fromUnixTimestamp64Nano(arrayJoin([toInt64(-9223372036854775808), toInt64(-9223372036854775807), toInt64(-1), toInt64(0), toInt64(1), toInt64(9223372036854775806), toInt64(9223372036854775807)]), 'UTC') AS t
)
SETTINGS date_time_overflow_behavior = 'ignore';

SELECT '-- in the Kusto dialect';
SET enable_kusto_dialect = 1;
SET dialect = 'kusto';
t_kql_bin_values | summarize c = count() by b = bin(dt, 1h) | summarize bins = count(), total = sum(c), first = min(b), last = max(b);
t_kql_bin_values | where id < 3 | project id, t7, b = bin(t7, 1m), b_at = bin_at(t7, 1d, datetime(2020-01-01 06:00:00)) | sort by id asc;
SET dialect = 'clickhouse';

DROP TABLE t_kql_bin_values;
