-- On windows not longer than the step, `timeSeriesQuantileToGrid` and `timeSeriesMadToGrid` select the order statistics
-- from unsorted values. The results must be the same as on overlapping windows, whose values are kept sorted.

SET enable_time_series_aggregate_functions = 1;

DROP TABLE IF EXISTS ts;
CREATE TABLE ts (timestamp DateTime, value Float64) ENGINE = MergeTree ORDER BY timestamp;
INSERT INTO ts SELECT number + 1, multiIf(number % 401 = 3, nan, number % 233 = 5, inf, number % 307 = 7, -inf, ((number * 7919) % 101 - 50) / 4) FROM numbers(3000);

-- The `*_sorted` grids have a window of 300 (301) seconds ending at every second, the others a window equal to the step.
-- Each array lists the grid points where the two differ, a missing result included.
SELECT
    arrayFilter(j -> ifNull(toString(q[j]), 'NULL') != ifNull(toString(q_sorted[300 * j - 299]), 'NULL'), range(1, length(q) + 1)),
    arrayFilter(j -> ifNull(toString(q_odd[j]), 'NULL') != ifNull(toString(q_odd_sorted[301 * j - 300]), 'NULL'), range(1, length(q_odd) + 1)),
    arrayFilter(j -> ifNull(toString(mad[j]), 'NULL') != ifNull(toString(mad_sorted[300 * j - 299]), 'NULL'), range(1, length(mad) + 1)),
    arrayFilter(j -> ifNull(toString(mad_odd[j]), 'NULL') != ifNull(toString(mad_odd_sorted[301 * j - 300]), 'NULL'), range(1, length(mad_odd) + 1)),
    arrayFilter(j -> ifNull(toString(mad_f32[j]), 'NULL') != ifNull(toString(mad_f32_sorted[300 * j - 299]), 'NULL'), range(1, length(mad_f32) + 1))
FROM
(
    SELECT
        timeSeriesQuantileToGrid(300, 3000, 1, 300)(timestamp, value, 0.9) AS q_sorted,
        timeSeriesQuantileToGrid(300, 3000, 300, 300)(timestamp, value, 0.9) AS q,
        timeSeriesQuantileToGrid(301, 3000, 1, 301)(timestamp, value, 0.5) AS q_odd_sorted,
        timeSeriesQuantileToGrid(301, 3000, 301, 301)(timestamp, value, 0.5) AS q_odd,
        timeSeriesMadToGrid(300, 3000, 1, 300)(timestamp, value) AS mad_sorted,
        timeSeriesMadToGrid(300, 3000, 300, 300)(timestamp, value) AS mad,
        timeSeriesMadToGrid(301, 3000, 1, 301)(timestamp, value) AS mad_odd_sorted,
        timeSeriesMadToGrid(301, 3000, 301, 301)(timestamp, value) AS mad_odd,
        timeSeriesMadToGrid(300, 3000, 1, 300)(timestamp, value::Float32) AS mad_f32_sorted,
        timeSeriesMadToGrid(300, 3000, 300, 300)(timestamp, value::Float32) AS mad_f32
    FROM ts
);

-- The MAD of zeros is +0 whatever their signs, like `math.Abs` in Prometheus.
WITH [101, 102, 103]::Array(DateTime) AS timestamps, [0., -0., -0.]::Array(Float64) AS values
SELECT toString(timeSeriesMadToGrid(103, 103, 0, 10)(timestamps, values)), toString(timeSeriesMadToGrid(102, 103, 1, 10)(timestamps, values));

-- A window without samples has no result, also right after a window with them.
WITH [100]::Array(DateTime) AS timestamps, [1.]::Array(Float64) AS values
SELECT timeSeriesQuantileToGrid(100, 200, 100, 30)(timestamps, values, 0.5), timeSeriesMadToGrid(100, 200, 100, 30)(timestamps, values);

DROP TABLE ts;

-- Halving the two middle deviations separately would round both to zero.
-- Exercise both a single window and overlapping windows.
WITH [0, 1]::Array(UInt32) AS timestamps, [0., 1e-323] AS samples
SELECT timeSeriesMadToGrid(1, 1, 1, 2)(timestamps, samples), timeSeriesMadToGrid(1, 2, 1, 3)(timestamps, samples);

-- Averaging the deviations must not overflow either.
WITH [0, 1]::Array(UInt32) AS timestamps, [-1.7976931348623157e308, 1.7976931348623157e308] AS samples
SELECT timeSeriesMadToGrid(1, 1, 1, 2)(timestamps, samples), timeSeriesMadToGrid(1, 2, 1, 3)(timestamps, samples);
