-- Dropping a large reset must not lose a smaller reset still inside an overlapping window.
SET enable_time_series_aggregate_functions = 1;

-- The reset from 1e18 to 10 spans two buckets. At t=128 only the reset from 10 to 1 remains.
WITH
    [125, 126, 127, 128, 129]::Array(DateTime) AS ts,
    [1e18, 10., 1., 2., 3.] AS vals
SELECT
    arraySlice(timeSeriesRateToGrid(127, 129, 1, 3)(ts, vals), 2),
    arraySlice(timeSeriesIncreaseToGrid(127, 129, 1, 3)(ts, vals), 2);

-- 2^53 + 1 rounds to 2^53. The surviving reset contributes one even though the stored sum did not change.
WITH
    [125, 126, 127, 128]::Array(DateTime) AS ts,
    [9007199254740992., 1., 0., 1.] AS vals
SELECT
    timeSeriesRateToGrid(127, 128, 1, 3)(ts, vals)[2],
    timeSeriesIncreaseToGrid(127, 128, 1, 3)(ts, vals)[2];

-- Both sides of the infinite reset are inside the expiring bucket. Subtracting infinity would leave NaN.
WITH
    [121, 122, 123, 124, 125, 126, 127, 128, 129, 130]::Array(DateTime) AS ts,
    [inf, 10., 20., 1., 2., 3., 4., 5., 6., 7.] AS vals
SELECT
    arraySlice(timeSeriesRateToGrid(126, 130, 2, 6)(ts, vals), 2),
    arraySlice(timeSeriesIncreaseToGrid(126, 130, 2, 6)(ts, vals), 2);

-- A 7-second window splits each 3-second step. Compare the entire suffix with an independent evaluation.
WITH
    [121, 123, 124, 125, 126, 127, 128, 129, 130, 131, 132, 133]::Array(DateTime) AS ts,
    [1e12, 0.05, 0.1, 0.02, 0.03, 0.04, 0.05, 0.06, 0.07, 0.01, 0.02, 0.03] AS vals
SELECT
    arraySlice(timeSeriesRateToGrid(127, 133, 3, 7)(ts, vals), 2) = timeSeriesRateToGrid(130, 133, 3, 7)(ts, vals),
    arraySlice(timeSeriesIncreaseToGrid(127, 133, 3, 7)(ts, vals), 2) = timeSeriesIncreaseToGrid(130, 133, 3, 7)(ts, vals);
