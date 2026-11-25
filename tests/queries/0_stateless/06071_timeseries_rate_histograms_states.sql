-- The states of `timeSeriesIncreaseToGrid(samples, histograms)` keep every native histogram of a grid bucket in the order the
-- samples came in, and the result doesn't depend on that order: not on the order of the rows, of the samples of a row, or of the
-- merges. Of the samples at one timestamp one is used, the same one whatever the order is. Whether a sample is a counter reset
-- is detected from its counts and the counts of the sample before it; the counter reset hints are not used.
-- The grid point is 140 with the window 30, (110, 140], so all the samples are in one grid bucket.

SET enable_time_series_aggregate_functions = 1;

DROP TABLE IF EXISTS rt_series;
DROP TABLE IF EXISTS rt_states;
DROP TABLE IF EXISTS rt_series_states;

CREATE TABLE rt_series
(
    key UInt8,
    part UInt8,
    samples Array(Tuple(timestamp UInt32, value Float64)),
    histograms Array(Tuple(timestamp UInt32, is_float Bool, counter_reset_hint Enum8('unknown' = 0, 'reset' = 1, 'not_reset' = 2, 'gauge' = 3),
        schema Int8, zero_threshold Float64, sum Float64,
        count_int Int64, zero_count_int Int64, count_float Float64, zero_count_float Float64,
        positive_int Array(Tuple(index Int32, count Int64)), negative_int Array(Tuple(index Int32, count Int64)),
        positive_float Array(Tuple(index Int32, count Float64)), negative_float Array(Tuple(index Int32, count Float64)), custom_values Array(Float64)))
)
ENGINE = MergeTree ORDER BY (key, part);

-- The histograms are (timestamp, is_float, counter_reset_hint, schema, zero_threshold, sum, count_int, zero_count_int, count_float,
-- zero_count_float, positive_int, negative_int, positive_float, negative_float, custom_values). The counts of the samples at 120, 130
-- and 140 of 1 grow (10, 12, 14): the increase is the difference of the samples at 140 and 120, extrapolated.
INSERT INTO rt_series VALUES
    -- 1: one row
    (1, 0, [], [(120, false, 'unknown', 0, 0., 20., 10, 0, 0., 0., [(0, 4), (1, 6)], [], [], [], []),
                (130, false, 'unknown', 0, 0., 24., 12, 0, 0., 0., [(0, 5), (1, 7)], [], [], [], []),
                (140, false, 'unknown', 0, 0., 28., 14, 0, 0., 0., [(0, 6), (1, 8)], [], [], [], [])]),
    -- 2: the samples of 1 in two rows
    (2, 0, [], [(120, false, 'unknown', 0, 0., 20., 10, 0, 0., 0., [(0, 4), (1, 6)], [], [], [], [])]),
    (2, 1, [], [(130, false, 'unknown', 0, 0., 24., 12, 0, 0., 0., [(0, 5), (1, 7)], [], [], [], []),
                (140, false, 'unknown', 0, 0., 28., 14, 0, 0., 0., [(0, 6), (1, 8)], [], [], [], [])]),
    -- 3: the row of 1 twice: one sample of each timestamp is used
    (3, 0, [], [(120, false, 'unknown', 0, 0., 20., 10, 0, 0., 0., [(0, 4), (1, 6)], [], [], [], []),
                (130, false, 'unknown', 0, 0., 24., 12, 0, 0., 0., [(0, 5), (1, 7)], [], [], [], []),
                (140, false, 'unknown', 0, 0., 28., 14, 0, 0., 0., [(0, 6), (1, 8)], [], [], [], [])]),
    (3, 1, [], [(120, false, 'unknown', 0, 0., 20., 10, 0, 0., 0., [(0, 4), (1, 6)], [], [], [], []),
                (130, false, 'unknown', 0, 0., 24., 12, 0, 0., 0., [(0, 5), (1, 7)], [], [], [], []),
                (140, false, 'unknown', 0, 0., 28., 14, 0, 0., 0., [(0, 6), (1, 8)], [], [], [], [])]),
    -- 4: the rows of 2 in the other order: the grid bucket gets its samples out of time order
    (4, 0, [], [(130, false, 'unknown', 0, 0., 24., 12, 0, 0., 0., [(0, 5), (1, 7)], [], [], [], []),
                (140, false, 'unknown', 0, 0., 28., 14, 0, 0., 0., [(0, 6), (1, 8)], [], [], [], [])]),
    (4, 1, [], [(120, false, 'unknown', 0, 0., 20., 10, 0, 0., 0., [(0, 4), (1, 6)], [], [], [], [])]),
    -- 5: a row out of time order
    (5, 0, [], [(140, false, 'unknown', 0, 0., 28., 14, 0, 0., 0., [(0, 6), (1, 8)], [], [], [], []),
                (130, false, 'unknown', 0, 0., 24., 12, 0, 0., 0., [(0, 5), (1, 7)], [], [], [], []),
                (120, false, 'unknown', 0, 0., 20., 10, 0, 0., 0., [(0, 4), (1, 6)], [], [], [], [])]),
    -- 6: another row has another sample at 120, which loses to the one of the first row
    (6, 0, [], [(120, false, 'unknown', 0, 0., 20., 10, 0, 0., 0., [(0, 4), (1, 6)], [], [], [], []),
                (130, false, 'unknown', 0, 0., 24., 12, 0, 0., 0., [(0, 5), (1, 7)], [], [], [], []),
                (140, false, 'unknown', 0, 0., 28., 14, 0, 0., 0., [(0, 6), (1, 8)], [], [], [], [])]),
    (6, 1, [], [(120, false, 'unknown', 0, 0., 18., 9, 0, 0., 0., [(0, 4), (1, 5)], [], [], [], [])]),
    -- 7: the same, the sample at 120 of the other row wins: the increase is counted from it
    (7, 0, [], [(120, false, 'unknown', 0, 0., 20., 10, 0, 0., 0., [(0, 4), (1, 6)], [], [], [], []),
                (130, false, 'unknown', 0, 0., 24., 12, 0, 0., 0., [(0, 5), (1, 7)], [], [], [], []),
                (140, false, 'unknown', 0, 0., 28., 14, 0, 0., 0., [(0, 6), (1, 8)], [], [], [], [])]),
    (7, 1, [], [(120, false, 'unknown', 0, 0., 22., 11, 0, 0., 0., [(0, 4), (1, 7)], [], [], [], [])]),
    -- 8: the rows of 7 in the other order
    (8, 0, [], [(120, false, 'unknown', 0, 0., 22., 11, 0, 0., 0., [(0, 4), (1, 7)], [], [], [], [])]),
    (8, 1, [], [(120, false, 'unknown', 0, 0., 20., 10, 0, 0., 0., [(0, 4), (1, 6)], [], [], [], []),
                (130, false, 'unknown', 0, 0., 24., 12, 0, 0., 0., [(0, 5), (1, 7)], [], [], [], []),
                (140, false, 'unknown', 0, 0., 28., 14, 0, 0., 0., [(0, 6), (1, 8)], [], [], [], [])]),
    -- 9: two samples at 120 in one row, the first of which loses
    (9, 0, [], [(120, false, 'unknown', 0, 0., 18., 9, 0, 0., 0., [(0, 4), (1, 5)], [], [], [], []),
                (120, false, 'unknown', 0, 0., 20., 10, 0, 0., 0., [(0, 4), (1, 6)], [], [], [], []),
                (130, false, 'unknown', 0, 0., 24., 12, 0, 0., 0., [(0, 5), (1, 7)], [], [], [], []),
                (140, false, 'unknown', 0, 0., 28., 14, 0, 0., 0., [(0, 6), (1, 8)], [], [], [], [])]),
    -- 10: the samples of 1 with the hint `reset` at 130: the counts grow, so it is not a counter reset
    (10, 0, [], [(120, false, 'unknown', 0, 0., 20., 10, 0, 0., 0., [(0, 4), (1, 6)], [], [], [], []),
                 (130, false, 'reset', 0, 0., 24., 12, 0, 0., 0., [(0, 5), (1, 7)], [], [], [], []),
                 (140, false, 'not_reset', 0, 0., 28., 14, 0, 0., 0., [(0, 6), (1, 8)], [], [], [], [])]),
    -- 11: the counts fall at 130, a counter reset though its hint says there is none: the sample at 120 is added back
    (11, 0, [], [(120, false, 'unknown', 0, 0., 20., 10, 0, 0., 0., [(0, 4), (1, 6)], [], [], [], []),
                 (130, false, 'not_reset', 0, 0., 10., 5, 0, 0., 0., [(0, 2), (1, 3)], [], [], [], []),
                 (140, false, 'not_reset', 0, 0., 28., 14, 0, 0., 0., [(0, 6), (1, 8)], [], [], [], [])]),
    -- 12: the same in two rows, the newer one first
    (12, 0, [], [(130, false, 'not_reset', 0, 0., 10., 5, 0, 0., 0., [(0, 2), (1, 3)], [], [], [], []),
                 (140, false, 'not_reset', 0, 0., 28., 14, 0, 0., 0., [(0, 6), (1, 8)], [], [], [], [])]),
    (12, 1, [], [(120, false, 'unknown', 0, 0., 20., 10, 0, 0., 0., [(0, 4), (1, 6)], [], [], [], [])]),
    -- 13: two copies of the sample at 130 of 1 that differ in the hint only
    (13, 0, [], [(120, false, 'unknown', 0, 0., 20., 10, 0, 0., 0., [(0, 4), (1, 6)], [], [], [], []),
                 (130, false, 'reset', 0, 0., 24., 12, 0, 0., 0., [(0, 5), (1, 7)], [], [], [], [])]),
    (13, 1, [], [(130, false, 'not_reset', 0, 0., 24., 12, 0, 0., 0., [(0, 5), (1, 7)], [], [], [], []),
                 (140, false, 'unknown', 0, 0., 28., 14, 0, 0., 0., [(0, 6), (1, 8)], [], [], [], [])]),
    -- 14: the samples of 11 as float histograms
    (14, 0, [], [(120, true, 'unknown', 0, 0., 20., 0, 0, 10., 0., [], [], [(0, 4.), (1, 6.)], [], []),
                 (130, true, 'unknown', 0, 0., 10., 0, 0, 5., 0., [], [], [(0, 2.), (1, 3.)], [], []),
                 (140, true, 'unknown', 0, 0., 28., 0, 0, 14., 0., [], [], [(0, 6.), (1, 8.)], [], [])]),
    -- 15: the same, only the sample at 130 is a float histogram: the counts of the two flavours are compared
    (15, 0, [], [(120, false, 'unknown', 0, 0., 20., 10, 0, 0., 0., [(0, 4), (1, 6)], [], [], [], []),
                 (130, true, 'unknown', 0, 0., 10., 0, 0, 5., 0., [], [], [(0, 2.), (1, 3.)], [], []),
                 (140, false, 'unknown', 0, 0., 28., 14, 0, 0., 0., [(0, 6), (1, 8)], [], [], [], [])]),
    -- 16: integer counts that differ only beyond 2^53, where two integers are one `Float64`: 2^53 + 1, then 2^53. The counts are
    --     compared as `Float64`, as PromQL computes with histograms, so it is not a counter reset, and the increase has no
    --     observations.
    (16, 0, [], [(130, false, 'unknown', 0, 0., 2., 9007199254740993, 0, 0., 0., [(0, 9007199254740993)], [], [], [], []),
                 (140, false, 'unknown', 0, 0., 4., 9007199254740992, 0, 0., 0., [(0, 9007199254740992)], [], [], [], [])]);

SELECT '-- increase: (count, sum) of the result';
SELECT key, arrayMap(h -> (h.count_float, h.sum), increase.histograms)
FROM (SELECT key, timeSeriesIncreaseToGrid(140, 140, 10, 30)(samples, histograms) AS increase FROM rt_series GROUP BY key)
ORDER BY key;

SELECT '-- the same through the states of the rows, written to a table and merged';
CREATE TABLE rt_states ENGINE = MergeTree ORDER BY (key, part) AS
SELECT key, part, timeSeriesIncreaseToGridState(140, 140, 10, 30)(samples, histograms) AS increase
FROM rt_series GROUP BY key, part;

SELECT key, arrayMap(h -> (h.count_float, h.sum), increase.histograms)
FROM (SELECT key, timeSeriesIncreaseToGridMerge(140, 140, 10, 30)(increase) AS increase FROM rt_states GROUP BY key)
ORDER BY key;

SELECT '-- the same through one state per series, written to a table with its samples in the order they came in';
CREATE TABLE rt_series_states ENGINE = MergeTree ORDER BY key AS
SELECT key, timeSeriesIncreaseToGridState(140, 140, 10, 30)(samples, histograms) AS increase
FROM rt_series GROUP BY key;

SELECT key, arrayMap(h -> (h.count_float, h.sum), finalizeAggregation(increase).histograms)
FROM rt_series_states
ORDER BY key;

DROP TABLE rt_series_states;
DROP TABLE rt_states;
DROP TABLE rt_series;
