-- If a window has many times more values than a bucket, `timeSeriesQuantileToGrid` and `timeSeriesMadToGrid` move its sorted values in
-- blocks. The results must be the same as with a longer step, whose buckets are too large for that.

SET enable_time_series_aggregate_functions = 1;

DROP TABLE IF EXISTS ts;
CREATE TABLE ts (series UInt8, timestamp DateTime, value Float64) ENGINE = MergeTree ORDER BY (series, timestamp);

-- Series: repeated values with NaN and infinities, rising, falling, three distinct values. The gap is longer than the window.
INSERT INTO ts
WITH toFloat64(number) AS n
SELECT
    series,
    number + 1,
    [multiIf(number % 1201 = 3, nan, number % 233 = 5, inf, number % 307 = 7, -inf, ((n * 7919) % 101 - 50) / 4), n, -n, n % 3][series + 1]
FROM numbers(3000)
ARRAY JOIN range(4) AS series
WHERE number < 1500 OR number >= 2200;

-- A window of 600 samples has 600 buckets with a step of 1 second, 120 with 5 seconds and 30 with 20 seconds.
-- Each array lists the common grid points where the results differ, a missing result included.
SELECT
    series,
    phi,
    countIf(isNotNull(q_20s[j])) AS points,
    groupArrayIf(j, ifNull(toString(q_1s[20 * j - 19]), 'NULL') != ifNull(toString(q_20s[j]), 'NULL')) AS different_1s,
    groupArrayIf(j, ifNull(toString(q_5s[4 * j - 3]), 'NULL') != ifNull(toString(q_20s[j]), 'NULL')) AS different_5s
FROM
(
    SELECT
        series,
        phi,
        timeSeriesQuantileToGrid(100, 3000, 1, 600)(timestamp, value, phi) AS q_1s,
        timeSeriesQuantileToGrid(100, 3000, 5, 600)(timestamp, value, phi) AS q_5s,
        timeSeriesQuantileToGrid(100, 3000, 20, 600)(timestamp, value, phi) AS q_20s
    FROM ts
    ARRAY JOIN [0, 0.1, 0.5, 0.9, 1] AS phi
    GROUP BY series, phi
)
ARRAY JOIN arrayEnumerate(q_20s) AS j
GROUP BY series, phi
ORDER BY series, phi;

SELECT
    series,
    countIf(isNotNull(mad_20s[j])) AS points,
    groupArrayIf(j, ifNull(toString(mad_1s[20 * j - 19]), 'NULL') != ifNull(toString(mad_20s[j]), 'NULL')) AS different_1s,
    groupArrayIf(j, ifNull(toString(mad_5s[4 * j - 3]), 'NULL') != ifNull(toString(mad_20s[j]), 'NULL')) AS different_5s,
    groupArrayIf(j, ifNull(toString(mad_f32_1s[20 * j - 19]), 'NULL') != ifNull(toString(mad_f32_20s[j]), 'NULL')) AS different_f32_1s,
    groupArrayIf(j, ifNull(toString(mad_f32_5s[4 * j - 3]), 'NULL') != ifNull(toString(mad_f32_20s[j]), 'NULL')) AS different_f32_5s
FROM
(
    SELECT
        series,
        timeSeriesMadToGrid(100, 3000, 1, 600)(timestamp, value) AS mad_1s,
        timeSeriesMadToGrid(100, 3000, 5, 600)(timestamp, value) AS mad_5s,
        timeSeriesMadToGrid(100, 3000, 20, 600)(timestamp, value) AS mad_20s,
        timeSeriesMadToGrid(100, 3000, 1, 600)(timestamp, value::Float32) AS mad_f32_1s,
        timeSeriesMadToGrid(100, 3000, 5, 600)(timestamp, value::Float32) AS mad_f32_5s,
        timeSeriesMadToGrid(100, 3000, 20, 600)(timestamp, value::Float32) AS mad_f32_20s
    FROM ts
    GROUP BY series
)
ARRAY JOIN arrayEnumerate(mad_20s) AS j
GROUP BY series
ORDER BY series;

DROP TABLE ts;
