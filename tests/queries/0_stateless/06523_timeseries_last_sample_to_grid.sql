SET enable_time_series_aggregate_functions = 1;
SET print_pretty_type_names = 0;

CREATE TABLE ts_data (timestamp DateTime('UTC'), value Float64) ENGINE = MergeTree ORDER BY tuple();

INSERT INTO ts_data SELECT toDateTime(arrayJoin([11, 57, 71, 88, 89, 101, 127, 135, 151]) AS ts, 'UTC'), ts + 10000;
INSERT INTO ts_data SELECT toDateTime(arrayJoin([102, 104, 112, 113, 120]) AS ts, 'UTC'), ts + 10000;

-- For each grid point the result is the most recent sample within the window, or (NULL, NULL) if there is no such sample.
SELECT timeSeriesLastSampleToGrid(100, 200, 10, 15)(timestamp, value) FROM ts_data;

-- The same samples are returned by timeSeriesTimestampOfLastToGrid and timeSeriesLastToGrid.
SELECT arrayZip(timeSeriesTimestampOfLastToGrid(100, 200, 10, 15)(timestamp, value), timeSeriesLastToGrid(100, 200, 10, 15)(timestamp, value)) FROM ts_data;

-- The tuple elements are named `timestamp` and `value`, and they have the types of the arguments.
SELECT toTypeName(timeSeriesLastSampleToGrid(100, 200, 10, 15)(timestamp, value)) FROM ts_data;
SELECT toTypeName(timeSeriesLastSampleToGrid(100, 200, 10, 15)(timestamp::DateTime64(3, 'UTC'), value::Float32)) FROM ts_data;
SELECT toTypeName(timeSeriesLastSampleToGrid(100, 200, 10, 15)(toUnixTimestamp(timestamp), value)) FROM ts_data;

-- The timestamps and the values can be read by name.
WITH timeSeriesLastSampleToGrid(100, 200, 10, 15)(timestamp, value) AS last_samples
SELECT last_samples.timestamp, last_samples.value FROM ts_data;

-- A grid of one point: the latest sample of the time series.
WITH timeSeriesLastSampleToGrid(120, 120, 0, 15)(timestamp, value)[1] AS last_sample
SELECT last_sample.timestamp, last_sample.value, toTypeName(last_sample) FROM ts_data;

-- No samples at all.
SELECT timeSeriesLastSampleToGrid(100, 120, 10, 15)(timestamp, value) FROM ts_data WHERE timestamp > 1000;

-- Samples passed as two arrays and as an array of tuples.
WITH
    [110, 120, 130, 140, 190, 200, 210, 220, 230]::Array(DateTime('UTC')) AS timestamps,
    [1, 1, 3, 4, 5, 5, 8, 12, 13]::Array(Float32) AS values
SELECT timeSeriesLastSampleToGrid(90, 210, 15, 30)(timestamps, values);

WITH
    [110, 120, 130, 140, 190, 200, 210, 220, 230]::Array(DateTime('UTC')) AS timestamps,
    [1, 1, 3, 4, 5, 5, 8, 12, 13]::Array(Float32) AS values
SELECT timeSeriesLastSampleToGrid(90, 210, 15, 30)(arrayZip(timestamps, values));

-- Merging -State halves gives the same result as the direct call.
SELECT timeSeriesLastSampleToGridMerge(100, 200, 10, 15)(state)
FROM
(
    SELECT timeSeriesLastSampleToGridState(100, 200, 10, 15)(timestamp, value) AS state
    FROM ts_data
    GROUP BY toUnixTimestamp(timestamp) % 3
);

-- Fractional timestamps are returned with the fraction kept.
WITH
    [110.25, 120.75]::Array(DateTime64(3, 'UTC')) AS timestamps,
    [1, 2]::Array(Float64) AS values
SELECT timeSeriesLastSampleToGrid(121, 121, 0, 20)(timestamps, values);

-- Samples with the same timestamp are collapsed to the greatest value, a NaN loses to any other value.
WITH
    [100, 100, 110, 110]::Array(DateTime('UTC')) AS timestamps,
    [2, 5, nan, 3]::Array(Float64) AS values
SELECT timeSeriesLastSampleToGrid(100, 110, 10, 20)(timestamps, values);
