-- timeSeriesFromGrid(start, end, step, histograms) over a histogram grid (the element `histograms` of timeSeriesLastToGrid(samples, histograms),
-- see 05507_timeseries_last_to_grid_histograms) returns the histograms of the grid, its elements that aren't NULL, as the `histograms`
-- column of a TimeSeries table stores them, with the timestamps of their grid points. An empty array of values or histograms stands for a series without a
-- sample of that kind at any point and gives an empty array; any other array must have as many elements as the grid has points.

SET session_timezone = 'UTC';
SET print_pretty_type_names = 0;

DROP TABLE IF EXISTS grids;
CREATE TABLE grids
(
    key UInt8,
    histograms Array(Nullable(Tuple(is_float Bool, counter_reset_hint Enum8('unknown' = 0, 'reset' = 1, 'not_reset' = 2, 'gauge' = 3),
        schema Int8, zero_threshold Float64, sum Float64,
        count_int Int64, zero_count_int Int64, count_float Float64, zero_count_float Float64,
        positive_int Array(Tuple(index Int32, count Int64)), negative_int Array(Tuple(index Int32, count Int64)),
        positive_float Array(Tuple(index Int32, count Float64)), negative_float Array(Tuple(index Int32, count Float64)), custom_values Array(Float64))))
)
ENGINE = MergeTree ORDER BY key;

-- The tuples are (is_float, counter_reset_hint, schema, zero_threshold, sum, count_int, zero_count_int, count_float, zero_count_float,
-- positive_int, negative_int, positive_float, negative_float, custom_values).
INSERT INTO grids VALUES
    -- 1: histograms at the first and the third point, an integer and a float histogram
    (1, [(false, 'unknown', 0, 0., 1.5, 3, 0, 0., 0., [(0, 3)], [], [], [], []), NULL, (true, 'unknown', 0, 0., 5., 0, 0, 2.5, 0., [], [], [(0, 2.5)], [], [])]),
    -- 2: an empty grid
    (2, []),
    -- 3: a histogram at every point, every payload element used
    (3, [(false, 'not_reset', 3, 0.001, 1., 1, 1, 0., 0., [], [], [], [], []), (false, 'not_reset', -53, 0., 2., 2, 0, 0., 0., [(0, 2)], [], [], [], [1.5]), (false, 'unknown', 0, 0., 3., 3, 0, 0., 0., [(0, 1)], [(0, 2)], [], [], [])]),
    -- 4: no histogram at any point
    (4, [NULL, NULL, NULL]);

SELECT '-- the result type: the stored histogram tuples with the type of the timestamps';
SELECT toTypeName(timeSeriesFromGrid(toDateTime64(100, 3), toDateTime64(120, 3), 10, histograms)) FROM grids LIMIT 1;
SELECT toTypeName(timeSeriesFromGrid(toDateTime(100), toDateTime(120), 10, histograms)) FROM grids LIMIT 1;
SELECT toTypeName(timeSeriesFromGrid(100::UInt32, 120::UInt32, 10, histograms)) FROM grids LIMIT 1;

SELECT '-- the histograms of the grid with the timestamps of their points; an empty grid and a grid of NULLs give an empty array';
SELECT key, timeSeriesFromGrid(toDateTime64(100, 3), toDateTime64(120, 3), 10, histograms) FROM grids ORDER BY key;
SELECT key, timeSeriesFromGrid(100::UInt32, 120::UInt32, 10, histograms) FROM grids WHERE key = 1;

SELECT '-- a grid of one point';
SELECT key, timeSeriesFromGrid(toDateTime64(100, 3), toDateTime64(100, 3), 0, arraySlice(histograms, 1, 1)) FROM grids WHERE key = 1;

SELECT '-- an empty array of values gives an empty array too; a non-empty array must have as many elements as the grid has points';
SELECT timeSeriesFromGrid(toDateTime64(100, 3), toDateTime64(120, 3), 10, []::Array(Nullable(Float64)));
SELECT timeSeriesFromGrid(toDateTime64(100, 3), toDateTime64(120, 3), 10, []::Array(Float64));
SELECT timeSeriesFromGrid(toDateTime64(100, 3), toDateTime64(120, 3), 10, [1., NULL, 3.]);
SELECT timeSeriesFromGrid(toDateTime64(100, 3), toDateTime64(120, 3), 10, [1., 3.]); -- { serverError BAD_ARGUMENTS }
SELECT key, timeSeriesFromGrid(toDateTime64(100, 3), toDateTime64(110, 3), 10, histograms) FROM grids WHERE key = 2;
SELECT timeSeriesFromGrid(toDateTime64(100, 3), toDateTime64(110, 3), 10, histograms) FROM grids WHERE key = 1; -- { serverError BAD_ARGUMENTS }

DROP TABLE grids;
