-- The elapsed time is the exact difference of the DateTime64 ticks, at every scale and over the whole range.

-- Issue #142392: DateTime64(9) timestamps 100 ns apart.
SELECT v, nonNegativeDerivative(v, ts) OVER (ORDER BY ts) AS d
FROM VALUES('ts DateTime64(9, \'UTC\'), v Float64',
    ('2024-01-01 00:00:00.000000000', 100),
    ('2024-01-01 00:00:00.000000100', 200),
    ('2024-01-01 00:00:00.000000200', 300))
ORDER BY v;

-- DateTime64(7), one tick apart.
SELECT n, nonNegativeDerivative(m, ts) OVER (ORDER BY ts, n) AS d
FROM
(
    SELECT number AS n, toFloat64(number) AS m,
        CAST(toDateTime64('2024-01-01 00:00:00', 9, 'UTC') + toIntervalNanosecond(number * 100) AS DateTime64(7, 'UTC')) AS ts
    FROM numbers(3)
)
ORDER BY n;

-- DateTime64(8), one tick apart.
SELECT n, nonNegativeDerivative(m, ts) OVER (ORDER BY ts, n) AS d
FROM
(
    SELECT number AS n, toFloat64(number) AS m,
        CAST(toDateTime64('2024-01-01 00:00:00', 9, 'UTC') + toIntervalNanosecond(number * 10) AS DateTime64(8, 'UTC')) AS ts
    FROM numbers(3)
)
ORDER BY n;

-- DateTime64(9), ticks +0, +1, +1, +2: equal timestamps give 0, the next tick counts from the duplicate.
SELECT n, nonNegativeDerivative(m, ts) OVER (ORDER BY ts, n) AS d
FROM
(
    SELECT number AS n, toFloat64(number) AS m,
        toDateTime64('2024-01-01 00:00:00', 9, 'UTC') + toIntervalNanosecond(intDiv(number + 1, 2)) AS ts
    FROM numbers(4)
)
ORDER BY n;

-- DateTime64(6) in 2290, one microsecond apart.
SELECT n, nonNegativeDerivative(m, ts) OVER (ORDER BY ts, n) AS d
FROM
(
    SELECT number AS n, toFloat64(number) AS m,
        toDateTime64('2290-01-01 00:00:00', 6, 'UTC') + toIntervalMicrosecond(number) AS ts
    FROM numbers(3)
)
ORDER BY n;

-- DateTime64(9) in 1900 (negative ticks), one nanosecond apart.
SELECT n, nonNegativeDerivative(m, ts) OVER (ORDER BY ts, n) AS d
FROM
(
    SELECT number AS n, toFloat64(number) AS m,
        toDateTime64('1900-01-01 00:00:00', 9, 'UTC') + toIntervalNanosecond(number) AS ts
    FROM numbers(3)
)
ORDER BY n;

-- The whole DateTime64(9) range: the difference of the two timestamps does not fit Int64.
SELECT v, round(nonNegativeDerivative(v, ts) OVER (ORDER BY ts), 6) AS d
FROM VALUES('ts DateTime64(9, \'UTC\'), v Float64',
    ('1900-01-01 00:00:00.000000000', 0),
    ('2262-04-11 23:47:16.854775807', 1e10))
ORDER BY v;
