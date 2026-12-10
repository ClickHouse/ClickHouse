-- `timeSeriesGridSum` and `timeSeriesGridAvg`: the element-wise sum and mean of the grids of several series, PromQL's `sum` and `avg`.
-- Floats are aggregated as `sumForEach` and `avgForEach` aggregate them, native histograms in the float flavour as Prometheus 3.16.0
-- does: with Kahan-Babuska-Neumaier compensation, the result without empty buckets. A grid point with both kinds, or with custom and
-- exponential buckets, gets no result. The rows of a group are aggregated in the order of the inserts (`max_threads = 1`).
-- `timeSeriesGridCount` counts the series with a sample of either kind at each grid point, PromQL's `count`.

SET enable_time_series_aggregate_functions = 1;
SET max_threads = 1;

DROP TABLE IF EXISTS grids;
CREATE TABLE grids
(
    name String,
    values Array(Nullable(Float64)),
    histograms Array(Nullable(Tuple(is_float Bool, counter_reset_hint Enum8('unknown' = 0, 'reset' = 1, 'not_reset' = 2, 'gauge' = 3),
        schema Int8, zero_threshold Float64, sum Float64, count_int Int64, zero_count_int Int64, count_float Float64, zero_count_float Float64,
        positive_int Array(Tuple(index Int32, count Int64)), negative_int Array(Tuple(index Int32, count Int64)),
        positive_float Array(Tuple(index Int32, count Float64)), negative_float Array(Tuple(index Int32, count Float64)),
        custom_values Array(Float64))))
) ENGINE = Memory;

-- floats: as `sumForEach` and `avgForEach`.
INSERT INTO grids VALUES ('a_floats', [1, NULL], []), ('a_floats', [2, 3], []);
-- int: histograms with one layout; the second series has no histogram at the second grid point.
INSERT INTO grids VALUES
    ('b_int', [], [(true, 'unknown', 0, 0, 1.5, 0, 0, 3, 0, [], [], [(0, 1), (1, 2)], [], []),
                   (true, 'unknown', 0, 0, 2, 0, 0, 4, 0, [], [], [(0, 4)], [], [])]),
    ('b_int', [], [(true, 'unknown', 0, 0, 2.5, 0, 0, 5, 0, [], [], [(0, 2), (1, 3)], [], []),
                   NULL]);
-- schemas: the buckets 1 and 2 of schema 1 fall into the bucket 1 of schema 0, the lower resolution of the sum.
INSERT INTO grids VALUES
    ('c_schemas', [], [(true, 'unknown', 1, 0, 1, 0, 0, 2, 0, [], [], [(1, 1), (2, 1)], [], [])]),
    ('c_schemas', [], [(true, 'unknown', 0, 0, 1, 0, 0, 1, 0, [], [], [(1, 1)], [], [])]);
-- zero_threshold: the bucket (0.25, 0.5] of the second histogram goes into the wider zero bucket of the first one.
INSERT INTO grids VALUES
    ('d_zero_threshold', [], [(true, 'unknown', 0, 0.5, 2, 0, 0, 3, 1, [], [], [(0, 2)], [], [])]),
    ('d_zero_threshold', [], [(true, 'unknown', 0, 0.25, 3, 0, 0, 6, 1, [], [], [(-1, 4), (0, 1)], [], [])]);
-- custom: custom buckets with the same bounds.
INSERT INTO grids VALUES
    ('e_custom', [], [(true, 'unknown', -53, 0, 3, 0, 0, 6, 0, [], [], [(0, 1), (1, 2), (2, 3)], [], [0.1, 1])]),
    ('e_custom', [], [(true, 'unknown', -53, 0, 1, 0, 0, 2, 0, [], [], [(0, 1), (2, 1)], [], [0.1, 1])]);
-- custom_mismatch: different bounds, the sum has the bounds both have.
INSERT INTO grids VALUES
    ('f_custom_mismatch', [], [(true, 'unknown', -53, 0, 5, 0, 0, 10, 0, [], [], [(0, 1), (1, 2), (2, 3), (3, 4)], [], [0.1, 0.5, 1])]),
    ('f_custom_mismatch', [], [(true, 'unknown', -53, 0, 2, 0, 0, 3, 0, [], [], [(0, 1), (1, 1), (2, 1)], [], [0.1, 1])]);
-- mixed_kinds: a float and a histogram at the first grid point give nothing there.
INSERT INTO grids VALUES
    ('g_mixed_kinds', [1, 2], []),
    ('g_mixed_kinds', [], [(true, 'unknown', 0, 0, 1, 0, 0, 1, 0, [], [], [(0, 1)], [], []),
                           NULL]);
-- incompatible: custom and exponential buckets at the first grid point give nothing there.
INSERT INTO grids VALUES
    ('h_incompatible', [], [(true, 'unknown', 0, 0, 1, 0, 0, 1, 0, [], [], [(0, 1)], [], []),
                            (true, 'unknown', 0, 0, 2, 0, 0, 2, 0, [], [], [(0, 2)], [], [])]),
    ('h_incompatible', [], [(true, 'unknown', -53, 0, 1, 0, 0, 1, 0, [], [], [(0, 1)], [], [1]),
                            NULL]);
-- hints: a reset with no reset gives unknown, a gauge with any hint a gauge, equal hints stay.
INSERT INTO grids VALUES
    ('i_hints', [], [(true, 'reset', 0, 0, 1, 0, 0, 1, 0, [], [], [(0, 1)], [], []),
                     (true, 'gauge', 0, 0, 1, 0, 0, 1, 0, [], [], [(0, 1)], [], []),
                     (true, 'not_reset', 0, 0, 1, 0, 0, 1, 0, [], [], [(0, 1)], [], [])]),
    ('i_hints', [], [(true, 'not_reset', 0, 0, 1, 0, 0, 1, 0, [], [], [(0, 1)], [], []),
                     (true, 'not_reset', 0, 0, 1, 0, 0, 1, 0, [], [], [(0, 1)], [], []),
                     (true, 'not_reset', 0, 0, 1, 0, 0, 1, 0, [], [], [(0, 1)], [], [])]);
-- kahan: gauge float histograms with the counts 1e16, 1 and -1e16; the compensation keeps the 1 that a plain sum loses (it would give 0
-- and drop the bucket).
INSERT INTO grids VALUES
    ('j_kahan', [], [(true, 'gauge', 0, 0, 0, 0, 0, 1e16, 0, [], [], [(0, 1e16)], [], [])]),
    ('j_kahan', [], [(true, 'gauge', 0, 0, 0, 0, 0, 1, 0, [], [], [(0, 1)], [], [])]),
    ('j_kahan', [], [(true, 'gauge', 0, 0, 0, 0, 0, -1e16, 0, [], [], [(0, -1e16)], [], [])]);
-- infinite_sum: the sum of the observations is +Inf, so `timeSeriesGridAvg` computes the mean incrementally.
INSERT INTO grids VALUES
    ('k_infinite_sum', [], [(true, 'unknown', 0, 0, inf, 0, 0, 2, 0, [], [], [(0, 2)], [], [])]),
    ('k_infinite_sum', [], [(true, 'unknown', 0, 0, 1, 0, 0, 4, 0, [], [], [(0, 4)], [], [])]);
-- empty_buckets: the empty bucket of a single histogram is removed.
INSERT INTO grids VALUES
    ('l_empty_buckets', [], [(true, 'unknown', 0, 0, 1, 0, 0, 2, 0, [], [], [(0, 2), (1, 0)], [], [])]);

SELECT '-- sum: name, values, histograms as (hint, schema, zero threshold, zero count, count, sum, positive, negative, custom bounds)';
SELECT name, tupleElement(grid, 'values'),
    arrayMap(h -> (h.counter_reset_hint, h.schema, h.zero_threshold, h.zero_count_float, h.count_float, h.sum, h.positive_float,
        h.negative_float, h.custom_values), tupleElement(grid, 'histograms'))
FROM (SELECT name, timeSeriesGridSum(values, histograms) AS grid FROM grids GROUP BY name)
ORDER BY name;

SELECT '-- avg';
SELECT name, tupleElement(grid, 'values'),
    arrayMap(h -> (h.counter_reset_hint, h.schema, h.zero_threshold, h.zero_count_float, h.count_float, h.sum, h.positive_float,
        h.negative_float, h.custom_values), tupleElement(grid, 'histograms'))
FROM (SELECT name, timeSeriesGridAvg(values, histograms) AS grid FROM grids GROUP BY name)
ORDER BY name;

SELECT '-- count: the series with a float or a histogram at each grid point';
SELECT name, timeSeriesGridCount(values, histograms) FROM grids GROUP BY name ORDER BY name;

SELECT '-- count: a grid point without samples gets NULL';
SELECT timeSeriesGridCount(values, histograms) FROM grids WHERE name = 'g_mixed_kinds' AND empty(values);

SELECT '-- the results are float histograms';
SELECT DISTINCT h.is_float
FROM (SELECT timeSeriesGridSum(values, histograms) AS grid FROM grids GROUP BY name)
ARRAY JOIN tupleElement(grid, 'histograms') AS h
WHERE h IS NOT NULL;

SELECT '-- no rows';
SELECT timeSeriesGridSum(values, histograms), timeSeriesGridAvg(values, histograms), timeSeriesGridCount(values, histograms)
FROM grids WHERE 0;

SELECT '-- the states are serialized by a MergeTree table and merged';
DROP TABLE IF EXISTS states;
CREATE TABLE states
(
    name String,
    sum_state AggregateFunction(timeSeriesGridSum, Array(Nullable(Float64)), Array(Nullable(Tuple(is_float Bool,
        counter_reset_hint Enum8('unknown' = 0, 'reset' = 1, 'not_reset' = 2, 'gauge' = 3), schema Int8, zero_threshold Float64, sum Float64,
        count_int Int64, zero_count_int Int64, count_float Float64, zero_count_float Float64, positive_int Array(Tuple(index Int32, count Int64)),
        negative_int Array(Tuple(index Int32, count Int64)), positive_float Array(Tuple(index Int32, count Float64)),
        negative_float Array(Tuple(index Int32, count Float64)), custom_values Array(Float64))))),
    avg_state AggregateFunction(timeSeriesGridAvg, Array(Nullable(Float64)), Array(Nullable(Tuple(is_float Bool,
        counter_reset_hint Enum8('unknown' = 0, 'reset' = 1, 'not_reset' = 2, 'gauge' = 3), schema Int8, zero_threshold Float64, sum Float64,
        count_int Int64, zero_count_int Int64, count_float Float64, zero_count_float Float64, positive_int Array(Tuple(index Int32, count Int64)),
        negative_int Array(Tuple(index Int32, count Int64)), positive_float Array(Tuple(index Int32, count Float64)),
        negative_float Array(Tuple(index Int32, count Float64)), custom_values Array(Float64))))),
    count_state AggregateFunction(timeSeriesGridCount, Array(Nullable(Float64)), Array(Nullable(Tuple(is_float Bool,
        counter_reset_hint Enum8('unknown' = 0, 'reset' = 1, 'not_reset' = 2, 'gauge' = 3), schema Int8, zero_threshold Float64, sum Float64,
        count_int Int64, zero_count_int Int64, count_float Float64, zero_count_float Float64, positive_int Array(Tuple(index Int32, count Int64)),
        negative_int Array(Tuple(index Int32, count Int64)), positive_float Array(Tuple(index Int32, count Float64)),
        negative_float Array(Tuple(index Int32, count Float64)), custom_values Array(Float64)))))
) ENGINE = MergeTree ORDER BY name;
-- One state per row of `grids`, so that the merge adds the histograms of the rows; the sums of these groups are exact in any order.
INSERT INTO states
SELECT name, timeSeriesGridSumState(values, histograms), timeSeriesGridAvgState(values, histograms), timeSeriesGridCountState(values, histograms)
FROM (SELECT name, values, histograms, rowNumberInAllBlocks() AS input_row FROM grids) GROUP BY name, input_row;
SELECT name,
    tupleElement(timeSeriesGridSumMerge(sum_state), 'values') = tupleElement(any(direct_sum), 'values'),
    tupleElement(timeSeriesGridSumMerge(sum_state), 'histograms') = tupleElement(any(direct_sum), 'histograms'),
    tupleElement(timeSeriesGridAvgMerge(avg_state), 'histograms') = tupleElement(any(direct_avg), 'histograms'),
    timeSeriesGridCountMerge(count_state) = any(direct_count)
FROM states
INNER JOIN (SELECT name, timeSeriesGridSum(values, histograms) AS direct_sum, timeSeriesGridAvg(values, histograms) AS direct_avg,
                   timeSeriesGridCount(values, histograms) AS direct_count
            FROM grids GROUP BY name) AS direct USING (name)
WHERE name IN ('a_floats', 'b_int', 'd_zero_threshold', 'f_custom_mismatch', 'i_hints')
GROUP BY name
ORDER BY name;

SELECT '-- merged states with compensation terms: count and positive buckets of the sum and of the mean';
-- Two states, each the sum of two gauge float histograms: the counts 1e16 and 1 in one state, -1e16 and 1 in the other. Each state
-- keeps its 1 in a compensation term, and the terms are serialized. The merge must add the terms of both states: the sum is 2, where
-- a merge without the terms of the other state gives 1, and plain sums give 0.
DROP TABLE IF EXISTS kahan_grids;
CREATE TABLE kahan_grids AS grids;
INSERT INTO kahan_grids VALUES
    ('m_kahan_state_1', [], [(true, 'gauge', 0, 0, 0, 0, 0, 1e16, 0, [], [], [(0, 1e16)], [], [])]),
    ('m_kahan_state_1', [], [(true, 'gauge', 0, 0, 0, 0, 0, 1, 0, [], [], [(0, 1)], [], [])]),
    ('m_kahan_state_2', [], [(true, 'gauge', 0, 0, 0, 0, 0, -1e16, 0, [], [], [(0, -1e16)], [], [])]),
    ('m_kahan_state_2', [], [(true, 'gauge', 0, 0, 0, 0, 0, 1, 0, [], [], [(0, 1)], [], [])]);
INSERT INTO states
SELECT name, timeSeriesGridSumState(values, histograms), timeSeriesGridAvgState(values, histograms), timeSeriesGridCountState(values, histograms)
FROM kahan_grids GROUP BY name;
SELECT count(),
    arrayMap(h -> (h.count_float, h.positive_float), tupleElement(timeSeriesGridSumMerge(sum_state), 'histograms')),
    arrayMap(h -> (h.count_float, h.positive_float), tupleElement(timeSeriesGridAvgMerge(avg_state), 'histograms'))
FROM states
WHERE name IN ('m_kahan_state_1', 'm_kahan_state_2');
DROP TABLE kahan_grids;

SELECT '-- errors';
SELECT timeSeriesGridSum(values) FROM grids; -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT timeSeriesGridSum([1.], histograms) FROM grids; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT timeSeriesGridSum(values, tupleElement(histograms, 'sum')) FROM grids; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT timeSeriesGridSum(values, histograms) FROM grids WHERE name IN ('a_floats', 'i_hints'); -- { serverError BAD_ARGUMENTS }
SELECT timeSeriesGridCount(values) FROM grids; -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT timeSeriesGridCount([1.], histograms) FROM grids; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT timeSeriesGridCount(values, tupleElement(histograms, 'sum')) FROM grids; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT timeSeriesGridCount(values, histograms) FROM grids WHERE name IN ('a_floats', 'i_hints'); -- { serverError BAD_ARGUMENTS }

DROP TABLE states;
DROP TABLE grids;
