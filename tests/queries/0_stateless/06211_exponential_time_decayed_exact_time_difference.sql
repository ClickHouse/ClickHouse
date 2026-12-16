-- exponentialTimeDecayed* weight each row by the exact difference of integer, DateTime, DateTime64 and Decimal times.

-- DateTime64(9), 100 ns apart: every row decays by exp(-0.1) per step (Max: exp(-1)).
SELECT n,
    round(exponentialTimeDecayedSum(1e-6)(1, ts) OVER w, 6) AS s,
    round(exponentialTimeDecayedCount(1e-6)(ts) OVER w, 6) AS c,
    round(exponentialTimeDecayedAvg(1e-6)(n, ts) OVER w, 6) AS a,
    round(exponentialTimeDecayedMax(1e-7)(10 - n, ts) OVER w, 6) AS m
FROM (SELECT number AS n, toDateTime64('2024-01-01 00:00:00', 9, 'UTC') + toIntervalNanosecond(number * 100) AS ts FROM numbers(4))
WINDOW w AS (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
ORDER BY n;

-- Sliding frame, one row per block: the state carries the time across evaluate calls.
SELECT n,
    round(exponentialTimeDecayedSum(1e-6)(1, ts) OVER w, 6) AS s,
    round(exponentialTimeDecayedAvg(1e-6)(n, ts) OVER w, 6) AS a
FROM (SELECT number AS n, toDateTime64('2024-01-01 00:00:00', 9, 'UTC') + toIntervalNanosecond(number * 100) AS ts FROM numbers(4))
WINDOW w AS (ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)
ORDER BY n
SETTINGS max_block_size = 1;

-- Descending order: positive differences.
SELECT n, round(exponentialTimeDecayedSum(1e-6)(1, ts) OVER (ORDER BY ts DESC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), 6) AS s
FROM (SELECT number AS n, toDateTime64('2024-01-01 00:00:00', 9, 'UTC') + toIntervalNanosecond(number * 100) AS ts FROM numbers(4))
ORDER BY n DESC;

-- DateTime64(6), 1 us apart.
SELECT n, round(exponentialTimeDecayedSum(1e-6)(1, ts) OVER (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), 6) AS s
FROM (SELECT number AS n, toDateTime64('2024-01-01 00:00:00', 6, 'UTC') + toIntervalMicrosecond(number) AS ts FROM numbers(4))
ORDER BY n;

-- Int64, UInt64 and LowCardinality(Int64) nanosecond epochs, 1000 apart.
SELECT n,
    round(exponentialTimeDecayedSum(1000)(1, t) OVER (ORDER BY t ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), 6) AS s_int,
    round(exponentialTimeDecayedSum(1000)(1, toUInt64(t)) OVER (ORDER BY t ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), 6) AS s_uint,
    round(exponentialTimeDecayedSum(1000)(1, toLowCardinality(t)) OVER (ORDER BY t ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), 6) AS s_lc
FROM (SELECT number AS n, toUnixTimestamp64Nano(toDateTime64('2024-01-01 00:00:00', 9, 'UTC')) + number * 1000 AS t FROM numbers(4))
ORDER BY n;

-- Decimal(18, 9) seconds, 1 us apart.
SELECT n, round(exponentialTimeDecayedSum(1e-6)(1, t) OVER (ORDER BY t ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), 6) AS s
FROM (SELECT number AS n, toDecimal64(1704067200, 9) + toDecimal64(number, 9) / 1000000 AS t FROM numbers(4))
ORDER BY n;

-- DateTime64(9) before 1970: negative ticks.
SELECT n, round(exponentialTimeDecayedSum(1e-6)(1, ts) OVER (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), 6) AS s
FROM (SELECT number AS n, toDateTime64('1900-01-01 00:00:00', 9, 'UTC') + toIntervalNanosecond(number * 100) AS ts FROM numbers(4))
ORDER BY n;

-- A difference that does not fit in Int64.
SELECT ts, round(exponentialTimeDecayedSum(1e10)(1, ts) OVER (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), 6) AS s
FROM VALUES('ts DateTime64(9, \'UTC\')', ('1900-01-01 00:00:00.000000000'), ('2262-04-11 23:47:16.854775807'))
ORDER BY ts;
