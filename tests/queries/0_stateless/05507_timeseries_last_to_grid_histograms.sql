-- Tags: no-fasttest
-- Tag no-fasttest: `timeSeriesSelector` parses the selector with the PromQL parser, which needs ANTLR4, disabled in the fast-test build.

-- `timeSeriesLastToGrid(samples, histograms)`: PromQL `last_over_time` over a series with float samples and native histogram samples.
-- For every grid point the newest sample of either kind within the window wins, a float sample wins a tie. The result is a tuple of
-- two grids, `values` and `histograms`, following the contract of `VECTOR_GRID_WITH_HISTOGRAMS` in
-- src/Storages/TimeSeries/PrometheusQueryToSQL/SQLQueryPiece.h (NULL elements, empty arrays, stale samples; a stale marker is the NaN
-- 0x7FF0000000000002 in `sum` or in the float value).

SET allow_experimental_time_series_table = 1;
SET enable_time_series_aggregate_functions = 1;
SET session_timezone = 'UTC';
SET print_pretty_type_names = 0;

DROP TABLE IF EXISTS lt;
DROP TABLE IF EXISTS ts;

CREATE TABLE lt
(
    key UInt8,
    samples Array(Tuple(timestamp UInt32, value Float64)),
    histograms Array(Tuple(timestamp UInt32, is_float Bool, counter_reset_hint Enum8('unknown' = 0, 'reset' = 1, 'not_reset' = 2, 'gauge' = 3),
        schema Int8, zero_threshold Float64, sum Float64,
        count_int Int64, zero_count_int Int64, count_float Float64, zero_count_float Float64,
        positive_int Array(Tuple(index Int32, count Int64)), negative_int Array(Tuple(index Int32, count Int64)),
        positive_float Array(Tuple(index Int32, count Float64)), negative_float Array(Tuple(index Int32, count Float64)), custom_values Array(Float64)))
)
ENGINE = MergeTree ORDER BY key;

-- The tuples are (timestamp, is_float, counter_reset_hint, schema, zero_threshold, sum, count_int, zero_count_int, count_float, zero_count_float,
-- positive_int, negative_int, positive_float, negative_float, custom_values). The result has float histograms only: an integer
-- histogram is returned with its counts in `count_float`, `zero_count_float`, `positive_float` and `negative_float`.
INSERT INTO lt VALUES
    -- 1: a histogram-only series
    (1, [], [(100, false, 'unknown', 0, 0., 1.5, 1, 0, 0., 0., [(0, 1)], [], [], [], []), (120, false, 'not_reset', 0, 0., 3.5, 2, 0, 0., 0., [(0, 2)], [], [], [], [])]),
    -- 2: a float-only series
    (2, [(100, 1.), (120, 2.)], []),
    -- 3: a mixed series, the kinds alternate
    (3, [(100, 1.), (120, 2.)], [(110, false, 'unknown', 0, 0., 0.5, 3, 0, 0., 0., [(0, 3)], [], [], [], []), (130, false, 'not_reset', 0, 0., 0.75, 4, 0, 0., 0., [(0, 4)], [], [], [], [])]),
    -- 4: a float sample and a histogram sample at the same timestamp: the float sample wins
    (4, [(100, 7.)], [(100, false, 'unknown', 0, 0., 9., 9, 0, 0., 0., [(0, 9)], [], [], [], [])]),
    -- 5: one series in two rows, merged by the aggregate
    (5, [(100, 1.)], [(110, false, 'unknown', 0, 0., 1., 1, 0, 0., 0., [(0, 1)], [], [], [], [])]),
    (5, [], [(120, false, 'not_reset', 0, 0., 2., 2, 0, 0., 0., [(0, 2)], [], [], [], [])]),
    -- 6: two histograms at one timestamp in different rows: the greatest count wins; an older float sample loses to them
    (6, [], [(100, false, 'unknown', 0, 0., 5., 5, 0, 0., 0., [(0, 5)], [], [], [], [])]),
    (6, [], [(100, false, 'unknown', 0, 0., 7., 7, 0, 0., 0., [(0, 7)], [], [], [], [])]),
    (6, [(90, 3.)], []),
    -- 7: a float histogram
    (7, [], [(100, true, 'unknown', 0, 0., 2.5, 0, 0, 2.5, 0., [], [], [(0, 2.5)], [], [])]),
    -- 8: no samples of either kind
    (8, [], []),
    -- 9: a stale histogram newer than a float sample: the float sample is hidden, the histogram is NULL
    (9, [(100, 1.)], [(110, false, 'unknown', 0, 0., reinterpretAsFloat64(toUInt64(9218868437227405314)), 0, 0, 0., 0., [], [], [], [], [])]),
    -- 10: a stale histogram older than a real histogram: the real one wins where it is in the window
    (10, [], [(100, false, 'unknown', 0, 0., reinterpretAsFloat64(toUInt64(9218868437227405314)), 0, 0, 0., 0., [], [], [], [], []), (110, false, 'not_reset', 0, 0., 5., 5, 0, 0., 0., [(0, 5)], [], [], [], [])]),
    -- 11: a stale histogram older than a float sample: the float sample wins where it is in the window
    (11, [(110, 4.)], [(100, false, 'unknown', 0, 0., reinterpretAsFloat64(toUInt64(9218868437227405314)), 0, 0, 0., 0., [], [], [], [], [])]),
    -- 12: a stale float value newer than a histogram: the stale value is written as is, the histogram is NULL
    (12, [(110, reinterpretAsFloat64(toUInt64(9218868437227405314)))], [(100, false, 'unknown', 0, 0., 6., 6, 0, 0., 0., [(0, 6)], [], [], [], [])]);

SELECT '-- the result type';
SELECT toTypeName(timeSeriesLastToGrid(100, 130, 10, 15)(samples, histograms)) FROM lt;

SELECT '-- the grid 100, 110, 120, 130 with the window 15: values and (count_float, sum) of the histograms';
SELECT key, r.values, arrayMap(h -> (h.count_float, h.sum), r.histograms)
FROM (SELECT key, timeSeriesLastToGrid(100, 130, 10, 15)(samples, histograms) AS r FROM lt GROUP BY key)
ORDER BY key;

SELECT '-- every field but `timestamp`: a float histogram as stored, an integer one as a float one';
SELECT r.histograms FROM (SELECT timeSeriesLastToGrid(100, 100, 10, 15)(samples, histograms) AS r FROM lt WHERE key = 7);
SELECT r.histograms FROM (SELECT timeSeriesLastToGrid(110, 110, 10, 15)(samples, histograms) AS r FROM lt WHERE key = 3);

SELECT '-- a window ending before the samples';
SELECT r.values, r.histograms FROM (SELECT timeSeriesLastToGrid(50, 80, 10, 15)(samples, histograms) AS r FROM lt WHERE key = 3);

SELECT '-- Float32 values keep their type, as without histograms';
SELECT toTypeName(r.values), r.values
FROM (SELECT timeSeriesLastToGrid(100, 130, 10, 15)(CAST(samples, 'Array(Tuple(UInt32, Float32))'), histograms) AS r FROM lt WHERE key = 2);

SELECT '-- the states are serialized between the shards';
-- Rows 3, 5, 6, 9 and 12: both kinds, a series in two rows, duplicates, both stale rules.
SELECT key, r.values, arrayMap(h -> (h.count_float, h.sum), r.histograms)
FROM (SELECT key, timeSeriesLastToGrid(100, 130, 10, 15)(samples, histograms) AS r FROM remote('127.0.0.{1,2}', currentDatabase(), lt) WHERE key IN (3, 5, 6, 9, 12) GROUP BY key)
ORDER BY key;

SELECT '-- the argument types are checked: the timestamps of both arrays must have the same type, the histograms must have the stored shape';
SELECT timeSeriesLastToGrid(100, 130, 10, 15)(CAST(samples, 'Array(Tuple(DateTime64(3), Float64))'), histograms) FROM lt; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT timeSeriesLastToGrid(100, 130, 10, 15)(samples, samples) FROM lt; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT timeSeriesLastToGrid(100, 130, 10, 15)(samples, arrayMap(s -> (s.timestamp, s.value, 0), samples)) FROM lt; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

SELECT '-- several histograms per bucket: the newest of a bucket wins, whatever the order of the samples in the row and across the rows';
-- The buckets of the grid are (g - 10, g - 5] and (g - 5, g]. The histograms carry their timestamp as the count and `sum`.
-- 13: two rows of one series, the samples interleaving in time, both out of time order within the row (109 before 107, 119 before 117), so
--     the newest of a bucket is not its last added sample and the merge of the rows picks the newest from either row at every grid point;
--     the float sample at 110 is newer than the histogram at 109.
-- 14: one row with two histograms at one timestamp (the greatest count wins) followed by an older histogram, which never becomes the newest.
-- 15: one row with the histograms of one bucket in time order, the newest followed by a histogram at its timestamp with a smaller count,
--     which loses the tie.
INSERT INTO lt VALUES
    (13, [], arrayMap(t -> (t, false, 'unknown', 0, 0., toFloat64(t), t, 0, 0., 0., [(0, t)], [], [], [], []), [109, 97, 101, 107, 121, 129, 113])),
    (13, [(110, 5.)], arrayMap(t -> (t, false, 'unknown', 0, 0., toFloat64(t), t, 0, 0., 0., [(0, t)], [], [], [], []), [99, 103, 119, 111, 127, 117, 123])),
    (14, [], [(100, false, 'unknown', 0, 0., 5., 5, 0, 0., 0., [(0, 5)], [], [], [], []), (100, false, 'unknown', 0, 0., 7., 7, 0, 0., 0., [(0, 7)], [], [], [], []), (98, false, 'unknown', 0, 0., 1., 1, 0, 0., 0., [(0, 1)], [], [], [], [])]),
    (15, [], [(101, false, 'unknown', 0, 0., 101., 101, 0, 0., 0., [(0, 101)], [], [], [], []), (102, false, 'unknown', 0, 0., 102., 102, 0, 0., 0., [(0, 102)], [], [], [], []), (104, false, 'unknown', 0, 0., 104., 104, 0, 0., 0., [(0, 104)], [], [], [], []), (104, false, 'unknown', 0, 0., 4., 4, 0, 0., 0., [(0, 4)], [], [], [], [])]);
SELECT key, r.values, arrayMap(h -> (h.count_float, h.sum), r.histograms)
FROM (SELECT key, timeSeriesLastToGrid(100, 130, 10, 15)(samples, histograms) AS r FROM lt WHERE key IN (13, 14, 15) GROUP BY key)
ORDER BY key;

SELECT '-- the same through the serialized states';
SELECT key, r.values, arrayMap(h -> (h.count_float, h.sum), r.histograms)
FROM (SELECT key, timeSeriesLastToGrid(100, 130, 10, 15)(samples, histograms) AS r FROM remote('127.0.0.{1,2}', currentDatabase(), lt) WHERE key IN (13, 14, 15) GROUP BY key)
ORDER BY key;

SELECT '-- over the columns of timeSeriesSelector: the rows of the buckets of a series are merged';
CREATE TABLE ts ENGINE = TimeSeries SETTINGS samples_bucket_step_seconds = 60, recent_samples_ttl_seconds = 0;
INSERT INTO ts (metric_name, tags, samples, histograms)
SELECT 'm', map('job', 'api'), [(toDateTime64(100, 3), 1.), (toDateTime64(120, 3), 2.)],
    CAST([(toDateTime64(110, 3), 3, 0.5, [(0, 3)]), (toDateTime64(130, 3), 4, 0.75, [(0, 4)])],
         'Array(Tuple(timestamp DateTime64(3), count_int Int64, sum Float64, positive_int Array(Tuple(Int32, Int64))))');
SELECT count() FROM timeSeriesSelector(ts, 'm', 0, 1000, 'samples_and_histograms');
SELECT r.values, arrayMap(h -> (h.count_float, h.sum), r.histograms)
FROM (SELECT timeSeriesLastToGrid(100, 130, 10, 15)(samples, histograms) AS r FROM timeSeriesSelector(ts, 'm', 0, 1000, 'samples_and_histograms') GROUP BY id);

DROP TABLE ts;
DROP TABLE lt;
