-- Fractional duration strings with excess digits are truncated to the timestamp scale, and out-of-range values are rejected.

SET enable_time_series_aggregate_functions = 1;

SELECT timeSeriesLastToGrid(0, 0, 1, '0.9999999999999999999')(toDateTime64(0, 3), 1.);
SELECT timeSeriesLastToGrid(0, 0, '1e10', 1)(fromUnixTimestamp64Nano(0), 1.); -- { serverError BAD_ARGUMENTS }
