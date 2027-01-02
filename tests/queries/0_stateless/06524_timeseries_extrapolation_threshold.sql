-- The first and last windows have a 33s gap at opposite ends. At 1.1 times the 30s sample interval,
-- Prometheus extrapolates by only 15s. In the middle window both gaps are 30s and count in full.
SET enable_time_series_aggregate_functions = 1;

WITH
    [33, 63, 93]::Array(DateTime64(3)) AS ts_ms,
    ts_ms::Array(DateTime64(6)) AS ts_us,
    ts_ms::Array(DateTime64(9)) AS ts_ns,
    [100., 130., 160.] AS values
SELECT
    timeSeriesRateToGrid(120, 126, 3, 120)(ts_ms, values),
    timeSeriesRateToGrid(120, 126, 3, 120)(ts_us, values),
    timeSeriesRateToGrid(120, 126, 3, 120)(ts_ns, values),
    timeSeriesIncreaseToGrid(120, 126, 3, 120)(ts_us, values),
    timeSeriesDeltaToGrid(120, 126, 3, 120)(ts_ns, values);
