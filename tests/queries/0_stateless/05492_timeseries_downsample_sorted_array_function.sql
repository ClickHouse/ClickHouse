-- Function `timeSeriesDownsampleSortedArray` keeps the last sample of each interval (k * interval, (k + 1) * interval]
-- counted from the Unix epoch.

SET session_timezone = 'UTC';
SET enable_time_series_table = 1;
SET print_pretty_type_names = 0;

SELECT '-- UInt32 timestamps';
WITH [(100, 1.), (110, 2.), (119, 3.), (120, 4.), (150, 5.)]::Array(Tuple(UInt32, Float64)) AS samples
SELECT timeSeriesDownsampleSortedArray(samples, 20) AS interval_20,
       timeSeriesDownsampleSortedArray(samples, 1) AS interval_1,
       timeSeriesDownsampleSortedArray(samples, 1000) AS one_interval,
       timeSeriesDownsampleSortedArray([(100, 1.)]::Array(Tuple(UInt32, Float64)), 20) AS single_sample,
       timeSeriesDownsampleSortedArray([]::Array(Tuple(UInt32, Float64)), 20) AS empty_array
FORMAT Vertical;

SELECT '-- a sample at exactly the end of an interval belongs to that interval and is kept';
WITH arrayMap(i -> (toDateTime(i * 900, 'UTC'), toFloat64(i)), range(8)) AS samples
SELECT arrayMap(x -> formatDateTime(x.1, '%H:%i'), timeSeriesDownsampleSortedArray(samples, 3600));
SELECT timeSeriesDownsampleSortedArray([(99, 1.), (100, 2.), (101, 3.)]::Array(Tuple(UInt32, Float64)), 20);
SELECT timeSeriesDownsampleSortedArray([(0, 1.), (1, 2.)]::Array(Tuple(UInt32, Float64)), 20);

SELECT '-- duplicate timestamps belong to the same interval: the last one is kept';
SELECT timeSeriesDownsampleSortedArray([(101, 1.), (110, 2.), (120, 3.), (120, 4.), (130, 5.)]::Array(Tuple(UInt32, Float64)), 20);

SELECT '-- DateTime and DateTime64 timestamps';
SELECT timeSeriesDownsampleSortedArray([(toDateTime(100), 1.), (toDateTime(110), 2.), (toDateTime(120), 3.)], 20);
SELECT timeSeriesDownsampleSortedArray([('2025-06-01 00:00:15'::DateTime64(3), 1.), ('2025-06-01 00:00:45'::DateTime64(3), 2.), ('2025-06-01 00:01:15'::DateTime64(3), 3.)], 60);

SELECT '-- the intervals count from the Unix epoch in UTC for any timezone of the timestamps';
SELECT arrayMap(x -> toUnixTimestamp(x.1), timeSeriesDownsampleSortedArray(arrayMap(i -> (toDateTime64(i, 3, 'Asia/Kolkata'), toFloat64(i)), range(70)), 7));

SELECT '-- the intervals before the epoch are left-open and right-closed too, at any precision';
SELECT arrayMap(x -> toUnixTimestamp64Second(x.1), timeSeriesDownsampleSortedArray(arrayMap(i -> (toDateTime64(i - 60, 3), toFloat64(i)), range(60)), 20));
SELECT arrayMap(x -> x.2, timeSeriesDownsampleSortedArray([(fromUnixTimestamp64Micro(-20000001), 1.), (fromUnixTimestamp64Micro(-20000000), 2.), (fromUnixTimestamp64Micro(-19999999), 3.)], 20));

SELECT '-- one array per row, a constant array';
SELECT number, arrayMap(x -> x.2, timeSeriesDownsampleSortedArray(arrayMap(i -> (toUInt32(i), i), range(number)), 3)) FROM numbers(8);
SELECT arrayMap(x -> x.2, timeSeriesDownsampleSortedArray([(1, 1), (2, 2), (3, 3)]::Array(Tuple(UInt32, UInt8)), 3)) FROM numbers(2);

SELECT '-- the function is idempotent and the levels compose';
WITH arrayMap(i -> (toDateTime64(i * 7, 3), toFloat64(i)), range(500)) AS samples
SELECT timeSeriesDownsampleSortedArray(timeSeriesDownsampleSortedArray(samples, 60), 60) = timeSeriesDownsampleSortedArray(samples, 60),
       timeSeriesDownsampleSortedArray(timeSeriesDownsampleSortedArray(samples, 60), 300) = timeSeriesDownsampleSortedArray(samples, 300),
       length(timeSeriesDownsampleSortedArray(samples, 300));

SELECT '-- the array is not checked to be sorted: a sample followed by a sample of another interval is kept';
SELECT timeSeriesDownsampleSortedArray([(150, 1.), (101, 2.), (110, 3.), (30, 4.)]::Array(Tuple(UInt32, Float64)), 20);

SELECT '-- the type of the result: the names of the tuple elements are kept, the `SimpleAggregateFunction` wrapper is not';
DROP TABLE IF EXISTS downsample_samples;
CREATE TABLE downsample_samples
(
    id UInt8,
    samples SimpleAggregateFunction(timeSeriesGroupArray, Array(Tuple(timestamp DateTime64(3), value Float64)))
) ENGINE = AggregatingMergeTree ORDER BY id;
INSERT INTO downsample_samples SELECT 1, [(toDateTime64(1, 3), 1.), (toDateTime64(2, 3), 2.)];
INSERT INTO downsample_samples SELECT 1, [(toDateTime64(3, 3), 3.), (toDateTime64(21, 3), 4.)];
SELECT toTypeName(timeSeriesDownsampleSortedArray(samples, 20)) FROM downsample_samples LIMIT 1;
SELECT arrayMap(x -> x.2, timeSeriesDownsampleSortedArray(timeSeriesGroupArray(samples), 20)) FROM downsample_samples;
DROP TABLE downsample_samples;

SELECT '-- histogram samples: the hint of a kept sample whose predecessor is removed is detected again against the new predecessor';
DROP TABLE IF EXISTS downsample_histograms;
CREATE TABLE downsample_histograms
(
    scenario String,
    h Array(Tuple(timestamp UInt32, is_float Bool, counter_reset_hint Enum8('unknown' = 0, 'reset' = 1, 'not_reset' = 2, 'gauge' = 3),
                  schema Int8, zero_threshold Float64,
                  sum Float64, count_int Int64, zero_count_int Int64, count_float Float64, zero_count_float Float64,
                  positive_int Array(Tuple(index Int32, count Int64)), negative_int Array(Tuple(index Int32, count Int64)),
                  positive_float Array(Tuple(index Int32, count Float64)), negative_float Array(Tuple(index Int32, count Float64)),
                  custom_values Array(Float64)))
) ENGINE = Memory;

-- The samples are (timestamp, count, hint).
INSERT INTO downsample_histograms
SELECT scenario, arrayMap(s -> (s.1, 0, s.3, 0, 0., toFloat64(s.2), s.2, s.2, 0., 0., [], [], [], [], []), samples)
FROM values('scenario String, samples Array(Tuple(UInt32, Int64, UInt8))',
    -- A reset between two kept samples which their counts show: 7 < 100.
    ('1 reset is visible', [(19, 100, 0), (21, 5, 1), (39, 7, 2), (41, 8, 2), (59, 9, 2)]),
    -- A reset between two kept samples which their counts don't show: the hint says what the data says.
    ('2 reset is hidden', [(19, 100, 0), (21, 5, 1), (39, 150, 2)]),
    -- Gauge markers describe the samples themselves.
    ('3 gauge', [(1, 10, 3), (19, 5, 3), (21, 7, 3), (39, 3, 3)]),
    -- Nothing is removed: the hints are kept, even one which the data doesn't confirm.
    ('4 nothing is removed', [(19, 100, 0), (39, 5, 2), (59, 6, 1)]),
    -- The first kept sample has no predecessor; a kept sample which keeps its predecessor keeps its hint.
    ('5 predecessor is kept', [(1, 1, 0), (19, 2, 2), (39, 1, 2), (41, 5, 2), (59, 6, 2)]));

SELECT scenario, arrayMap(s -> (s.timestamp, s.count_int, s.counter_reset_hint), timeSeriesDownsampleSortedArray(h, 20))
FROM downsample_histograms ORDER BY scenario;
DROP TABLE downsample_histograms;

SELECT '-- invalid arguments';
SELECT timeSeriesDownsampleSortedArray([(100, 1.)]::Array(Tuple(UInt32, Float64)), 0); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT timeSeriesDownsampleSortedArray([(toDateTime64(0, 9), 1.)], 9223372036854775807); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT timeSeriesDownsampleSortedArray([(100, 1.)]::Array(Tuple(UInt32, Float64)), 20.5); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT timeSeriesDownsampleSortedArray([(100, 1.)]::Array(Tuple(UInt32, Float64)), number + 1) FROM numbers(2); -- { serverError ILLEGAL_COLUMN }
SELECT timeSeriesDownsampleSortedArray([100, 110], 20); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT timeSeriesDownsampleSortedArray([('a', 1.)], 20); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
