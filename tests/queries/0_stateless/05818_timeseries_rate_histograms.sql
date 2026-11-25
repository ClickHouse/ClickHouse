-- `timeSeriesRateToGrid`, `timeSeriesIncreaseToGrid`, `timeSeriesDeltaToGrid`, `timeSeriesInstantRateToGrid` and
-- `timeSeriesInstantDeltaToGrid` over `(samples, histograms)`: PromQL `rate`, `increase`, `delta`, `irate` and `idelta` over native
-- histograms, as Prometheus computes them. A result histogram is a float histogram with the gauge hint, a grid point without one is
-- NULL; a window with samples of both kinds gives nothing for the rate family.

SET enable_time_series_aggregate_functions = 1;
SET print_pretty_type_names = 0;

DROP TABLE IF EXISTS rt;

CREATE TABLE rt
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
-- positive_int, negative_int, positive_float, negative_float, custom_values). The grid point is 140 with the window 30, (110, 140]: for
-- samples at 120, 130 and 140 the extrapolation factor is 1.5 (the window starts 10 seconds before the first sample, as far as the samples
-- are apart). The buckets of schema 0 are (2^(i-1), 2^i].
INSERT INTO rt VALUES
    -- 1: a counter
    (1, [], [(120, false, 'unknown', 0, 0., 20., 10, 0, 0., 0., [(0, 4), (1, 6)], [], [], [], []),
             (130, false, 'unknown', 0, 0., 30., 15, 0, 0., 0., [(0, 6), (1, 9)], [], [], [], []),
             (140, false, 'unknown', 0, 0., 40., 20, 0, 0., 0., [(0, 8), (1, 12)], [], [], [], [])]),
    -- 2: a counter reset between the first two samples: the first one becomes an empty histogram
    (2, [], [(120, false, 'unknown', 0, 0., 20., 10, 0, 0., 0., [(0, 4), (1, 6)], [], [], [], []),
             (130, false, 'unknown', 0, 0., 8., 4, 0, 0., 0., [(0, 1), (1, 3)], [], [], [], []),
             (140, false, 'unknown', 0, 0., 18., 9, 0, 0., 0., [(0, 3), (1, 6)], [], [], [], [])]),
    -- 3: a counter reset between the last two samples: the histogram before it is added back
    (3, [], [(120, false, 'unknown', 0, 0., 20., 10, 0, 0., 0., [(0, 4), (1, 6)], [], [], [], []),
             (130, false, 'unknown', 0, 0., 30., 15, 0, 0., 0., [(0, 6), (1, 9)], [], [], [], []),
             (140, false, 'unknown', 0, 0., 10., 5, 0, 0., 0., [(0, 2), (1, 3)], [], [], [], [])]),
    -- 4: the hint "reset" of the second sample is not used: the counts grow, so it is not a counter reset
    (4, [], [(120, false, 'unknown', 0, 0., 20., 10, 0, 0., 0., [(0, 4), (1, 6)], [], [], [], []),
             (130, false, 'reset', 0, 0., 24., 12, 0, 0., 0., [(0, 5), (1, 7)], [], [], [], []),
             (140, false, 'not_reset', 0, 0., 28., 14, 0, 0., 0., [(0, 6), (1, 8)], [], [], [], [])]),
    -- 5: the same samples in two rows
    (5, [], [(120, false, 'unknown', 0, 0., 20., 10, 0, 0., 0., [(0, 4), (1, 6)], [], [], [], [])]),
    (5, [], [(130, false, 'reset', 0, 0., 24., 12, 0, 0., 0., [(0, 5), (1, 7)], [], [], [], []),
             (140, false, 'not_reset', 0, 0., 28., 14, 0, 0., 0., [(0, 6), (1, 8)], [], [], [], [])]),
    -- 6: the schema falls from 1 to 0: the difference is taken at the lowest schema of the window
    (6, [], [(120, false, 'unknown', 1, 0., 8., 4, 0, 0., 0., [(1, 2), (2, 2)], [], [], [], []),
             (130, false, 'unknown', 1, 0., 10., 5, 0, 0., 0., [(1, 2), (2, 3)], [], [], [], []),
             (140, false, 'unknown', 0, 0., 12., 6, 0, 0., 0., [(1, 6)], [], [], [], [])]),
    -- 7: the zero threshold grows from 0.5 to 1: the bucket (0.5, 1] of the first sample joins its zero bucket
    (7, [], [(120, false, 'unknown', 0, 0.5, 3., 3, 1, 0., 0., [(0, 1), (1, 1)], [], [], [], []),
             (140, false, 'unknown', 0, 1., 9., 6, 4, 0., 0., [(1, 2)], [], [], [], [])]),
    -- 8: custom buckets with the same bounds
    (8, [], [(120, false, 'unknown', -53, 0., 6., 6, 0, 0., 0., [(0, 2), (1, 3), (2, 1)], [], [], [], [1., 2.]),
             (140, false, 'unknown', -53, 0., 12., 12, 0, 0., 0., [(0, 4), (1, 5), (2, 3)], [], [], [], [1., 2.])]),
    -- 9: custom buckets with other bounds: the difference has the bounds of both, here 1 and +Inf
    (9, [], [(120, false, 'unknown', -53, 0., 6., 6, 0, 0., 0., [(0, 2), (1, 3), (2, 1)], [], [], [], [1., 2.]),
             (140, false, 'unknown', -53, 0., 12., 12, 0, 0., 0., [(0, 4), (1, 5), (2, 3)], [], [], [], [1., 3.])]),
    -- 10: exponential buckets, then custom buckets: a counter reset for `increase` and `irate`, no result for `delta` and `idelta`
    (10, [], [(120, false, 'unknown', 0, 0., 10., 10, 0, 0., 0., [(0, 4), (1, 6)], [], [], [], []),
              (140, false, 'unknown', -53, 0., 12., 12, 0, 0., 0., [(0, 12)], [], [], [], [1.])]),
    -- 11: float and histogram samples in one window
    (11, [(130, 5.)], [(120, false, 'unknown', 0, 0., 20., 10, 0, 0., 0., [(0, 4), (1, 6)], [], [], [], []),
                       (140, false, 'unknown', 0, 0., 40., 20, 0, 0., 0., [(0, 8), (1, 12)], [], [], [], [])]),
    -- 12: a single histogram
    (12, [], [(140, false, 'unknown', 0, 0., 40., 20, 0, 0., 0., [(0, 8), (1, 12)], [], [], [], [])]),
    -- 13: float samples only
    (13, [(120, 10.), (130, 15.), (140, 20.)], []),
    -- 14: two samples, the hint "reset" of the second one is not used: the counts grow
    (14, [], [(130, false, 'unknown', 0, 0., 24., 12, 0, 0., 0., [(0, 5), (1, 7)], [], [], [], []),
              (140, false, 'reset', 0, 0., 28., 14, 0, 0., 0., [(0, 6), (1, 8)], [], [], [], [])]),
    -- 15: the same samples in two rows
    (15, [], [(130, false, 'unknown', 0, 0., 24., 12, 0, 0., 0., [(0, 5), (1, 7)], [], [], [], [])]),
    (15, [], [(140, false, 'reset', 0, 0., 28., 14, 0, 0., 0., [(0, 6), (1, 8)], [], [], [], [])]),
    -- 16: the histograms of 1 and a float sample at 135: the newest two samples are of different kinds
    (16, [(135, 1.)], [(120, false, 'unknown', 0, 0., 20., 10, 0, 0., 0., [(0, 4), (1, 6)], [], [], [], []),
                       (130, false, 'unknown', 0, 0., 30., 15, 0, 0., 0., [(0, 6), (1, 9)], [], [], [], []),
                       (140, false, 'unknown', 0, 0., 40., 20, 0, 0., 0., [(0, 8), (1, 12)], [], [], [], [])]),
    -- 17: the histograms of 1 and a float sample at 115: the newest two samples are histograms
    (17, [(115, 1.)], [(120, false, 'unknown', 0, 0., 20., 10, 0, 0., 0., [(0, 4), (1, 6)], [], [], [], []),
                       (130, false, 'unknown', 0, 0., 30., 15, 0, 0., 0., [(0, 6), (1, 9)], [], [], [], []),
                       (140, false, 'unknown', 0, 0., 40., 20, 0, 0., 0., [(0, 8), (1, 12)], [], [], [], [])]),
    -- 18: float histograms
    (18, [], [(120, true, 'unknown', 0, 0., 20., 0, 0, 10., 0., [], [], [(0, 4.), (1, 6.)], [], []),
              (140, true, 'unknown', 0, 0., 40., 0, 0, 20., 0., [], [], [(0, 8.), (1, 12.)], [], [])]),
    -- 19: the samples of 1 in two rows, out of time order
    (19, [], [(130, false, 'unknown', 0, 0., 30., 15, 0, 0., 0., [(0, 6), (1, 9)], [], [], [], []),
              (140, false, 'unknown', 0, 0., 40., 20, 0, 0., 0., [(0, 8), (1, 12)], [], [], [], [])]),
    (19, [], [(120, false, 'unknown', 0, 0., 20., 10, 0, 0., 0., [(0, 4), (1, 6)], [], [], [], [])]);

SELECT '-- the result types: the tuple of both grids with `histograms`, the float grid without';
SELECT toTypeName(timeSeriesRateToGrid(140, 140, 10, 30)(samples, histograms)) FROM rt WHERE key = 1;
SELECT toTypeName(timeSeriesRateToGrid(140, 140, 10, 30)(samples)) FROM rt WHERE key = 1;
SELECT toTypeName(timeSeriesInstantDeltaToGrid(140, 140, 10, 30)(samples, histograms)) FROM rt WHERE key = 1;

SELECT '-- increase';
SELECT key, r.values, r.histograms
FROM (SELECT key, timeSeriesIncreaseToGrid(140, 140, 10, 30)(samples, histograms) AS r FROM rt GROUP BY key)
ORDER BY key;

SELECT '-- delta: no counter resets, the lower schema of the first and the last sample';
SELECT key, r.values, r.histograms
FROM (SELECT key, timeSeriesDeltaToGrid(140, 140, 10, 30)(samples, histograms) AS r FROM rt WHERE key IN (1, 3, 6, 10) GROUP BY key)
ORDER BY key;

SELECT '-- rate: increase per second of the window; (counter_reset_hint, count, sum, positive buckets) rounded';
SELECT key, r.values,
    arrayMap(h -> (h.counter_reset_hint, round(h.count_float, 6), round(h.sum, 6), arrayMap(b -> (b.index, round(b.count, 6)), h.positive_float)), r.histograms)
FROM (SELECT key, timeSeriesRateToGrid(140, 140, 10, 30)(samples, histograms) AS r FROM rt WHERE key IN (1, 8, 13) GROUP BY key)
ORDER BY key;

SELECT '-- irate: the newest two samples per second, the newer one alone after a counter reset';
SELECT key, r.values,
    arrayMap(h -> (h.counter_reset_hint, round(h.count_float, 6), round(h.sum, 6), arrayMap(b -> (b.index, round(b.count, 6)), h.positive_float)), r.histograms)
FROM (SELECT key, timeSeriesInstantRateToGrid(140, 140, 10, 30)(samples, histograms) AS r FROM rt WHERE key IN (1, 3, 10, 13, 14, 15, 16, 17) GROUP BY key)
ORDER BY key;

SELECT '-- idelta: the difference of the newest two samples';
SELECT key, r.values, r.histograms
FROM (SELECT key, timeSeriesInstantDeltaToGrid(140, 140, 10, 30)(samples, histograms) AS r FROM rt WHERE key IN (1, 3, 10) GROUP BY key)
ORDER BY key;

SELECT '-- a grid: windows with fewer than two samples give nothing, the others extrapolate by their own samples';
SELECT r.values, arrayMap(h -> (h.count_float, h.sum, h.positive_float), r.histograms)
FROM (SELECT timeSeriesIncreaseToGrid(120, 160, 10, 30)(samples, histograms) AS r FROM rt WHERE key = 1);

SELECT '-- the states are serialized between the shards: every sample comes twice and is deduplicated';
SELECT key, r.values, r.histograms
FROM (SELECT key, timeSeriesIncreaseToGrid(140, 140, 10, 30)(samples, histograms) AS r
      FROM remote('127.0.0.{1,2}', currentDatabase(), rt) WHERE key IN (1, 2, 3, 6, 7, 8, 9, 19) GROUP BY key)
ORDER BY key;
SELECT key, r.values, r.histograms
FROM (SELECT key, timeSeriesInstantDeltaToGrid(140, 140, 10, 30)(samples, histograms) AS r
      FROM remote('127.0.0.{1,2}', currentDatabase(), rt) WHERE key IN (1, 3) GROUP BY key)
ORDER BY key;

-- Sums of histograms whose buckets differ: computed in place until the operand has a bucket the result lacks, then into a new list of
-- buckets, both must give Prometheus's results. The grid point is 140 with the window 30, as above.
DROP TABLE IF EXISTS rl;
CREATE TABLE rl AS rt;
INSERT INTO rl VALUES
    -- 1: integer counts, then float counts, with the same buckets
    (1, [], [(120, false, 'unknown', 0, 0., 20., 10, 0, 0., 0., [(0, 4), (1, 6)], [], [], [], []),
             (140, true, 'unknown', 0, 0., 40., 0, 0, 20., 0., [], [], [(0, 8.), (1, 12.)], [], [])]),
    -- 2: a bucket appears in the last sample
    (2, [], [(120, false, 'unknown', 0, 0., 20., 10, 0, 0., 0., [(0, 4), (1, 6)], [], [], [], []),
             (130, false, 'unknown', 0, 0., 30., 15, 0, 0., 0., [(0, 6), (1, 9)], [], [], [], []),
             (140, false, 'unknown', 0, 0., 42., 21, 0, 0., 0., [(0, 8), (1, 12), (2, 1)], [], [], [], [])]),
    -- 3: the first and the last sample have the same buckets of schema 1, the sample between them has schema 0: the schema rising at
    -- 140 is a counter reset, so the sample at 130 is added back, and the difference is taken at the lowest schema of the window
    (3, [], [(120, false, 'unknown', 1, 0., 8., 4, 0, 0., 0., [(1, 2), (2, 2)], [], [], [], []),
             (130, false, 'unknown', 0, 0., 10., 5, 0, 0., 0., [(1, 5)], [], [], [], []),
             (140, false, 'unknown', 1, 0., 12., 6, 0, 0., 0., [(1, 3), (2, 3)], [], [], [], [])]),
    -- 4: a bucket with the same count in the first and the last sample is dropped from the difference
    (4, [], [(120, false, 'unknown', 0, 0., 20., 10, 0, 0., 0., [(0, 4), (1, 6)], [], [], [], []),
             (130, false, 'unknown', 0, 0., 24., 12, 0, 0., 0., [(0, 4), (1, 8)], [], [], [], []),
             (140, false, 'unknown', 0, 0., 28., 14, 0, 0., 0., [(0, 4), (1, 10)], [], [], [], [])]),
    -- 5: integer counts above 2^53 become Float64 before they are subtracted, as in Prometheus
    (5, [], [(130, false, 'unknown', 0, 0., 1., 1, 0, 0., 0., [(0, 1)], [], [], [], []),
             (140, false, 'unknown', 0, 0., 3., 9007199254740993, 0, 0., 0., [(0, 9007199254740993)], [], [], [], [])]),
    -- 6: the bucket (0.5, 1] lies within the zero bucket [-1, 1]: Prometheus doesn't subtract it, its count is in the zero count
    (6, [], [(120, false, 'unknown', 0, 1., 20., 11, 3, 0., 0., [(0, 2), (1, 6)], [], [], [], []),
             (140, false, 'unknown', 0, 1., 40., 18, 4, 0., 0., [(0, 5), (1, 9)], [], [], [], [])]),
    -- 7: a negative zero threshold, a counter reset between the first two samples: the empty histogram that replaces the first one
    -- widens the zero bucket of the difference to the threshold 0, as in Prometheus
    (7, [], [(120, false, 'unknown', 0, -1., 20., 10, 0, 0., 0., [(0, 4), (1, 6)], [], [], [], []),
             (130, false, 'unknown', 0, -1., 8., 4, 0, 0., 0., [(0, 1), (1, 3)], [], [], [], []),
             (140, false, 'unknown', 0, -1., 18., 9, 0, 0., 0., [(0, 3), (1, 6)], [], [], [], [])]),
    -- 8: a counter reset between the last two samples, the histogram added back has a bucket that the other ones lack
    (8, [], [(120, false, 'unknown', 0, 0., 40., 20, 0, 0., 0., [(0, 10), (2, 10)], [], [], [], []),
             (130, false, 'unknown', 0, 0., 60., 30, 0, 0., 0., [(0, 12), (1, 6), (2, 12)], [], [], [], []),
             (140, false, 'unknown', 0, 0., 8., 4, 0, 0., 0., [(0, 3), (2, 1)], [], [], [], [])]),
    -- 9: the zero threshold of the last sample lies within the populated bucket (0.5, 1] of the sample before it, a counter reset in
    -- Prometheus: the zero bucket of the difference widens to the bucket's bound 1, as in Prometheus
    (9, [], [(120, false, 'unknown', 0, 0., 20., 10, 0, 0., 0., [(0, 4), (1, 6)], [], [], [], []),
             (130, false, 'unknown', 0, 0., 30., 15, 0, 0., 0., [(0, 6), (1, 9)], [], [], [], []),
             (140, false, 'unknown', 0, 0.75, 40., 15, 6, 0., 0., [(0, 1), (1, 8)], [], [], [], [])]);

SELECT '-- the layout of the buckets: increase';
SELECT key, r.values, r.histograms
FROM (SELECT key, timeSeriesIncreaseToGrid(140, 140, 10, 30)(samples, histograms) AS r FROM rl WHERE key != 5 GROUP BY key)
ORDER BY key;

SELECT '-- the layout of the buckets: idelta';
SELECT key, r.values, r.histograms
FROM (SELECT key, timeSeriesInstantDeltaToGrid(140, 140, 10, 30)(samples, histograms) AS r FROM rl WHERE key IN (1, 5) GROUP BY key)
ORDER BY key;

DROP TABLE rl;

SELECT '-- the argument types are checked: the timestamps of both arrays must have the same type';
SELECT timeSeriesRateToGrid(140, 140, 10, 30)(CAST(samples, 'Array(Tuple(DateTime64(3), Float64))'), histograms) FROM rt; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT timeSeriesInstantRateToGrid(140, 140, 10, 30)(CAST(samples, 'Array(Tuple(DateTime64(3), Float64))'), histograms) FROM rt; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

DROP TABLE rt;
