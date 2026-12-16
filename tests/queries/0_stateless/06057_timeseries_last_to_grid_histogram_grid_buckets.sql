-- `timeSeriesLastToGrid(samples, histograms)`: the histogram samples are kept in grid buckets of their own, next to the grid buckets of
-- the float samples. The grid 100, 110, 120, 130 with the window 15 has the grid buckets (85, 90], (90, 95], ..., (125, 130].

SET enable_time_series_aggregate_functions = 1;
SET session_timezone = 'UTC';

DROP TABLE IF EXISTS lt_series;
DROP TABLE IF EXISTS lt_states;
DROP TABLE IF EXISTS lt_state_bytes;
DROP TABLE IF EXISTS lt_read_states;

CREATE TABLE lt_series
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

-- A histogram is (timestamp, is_float, counter_reset_hint, schema, zero_threshold, sum, count_int, zero_count_int, count_float,
-- zero_count_float, positive_int, negative_int, positive_float, negative_float, custom_values); the generated ones carry `c` as
-- `count_int` and `sum`. The result has float histograms only, so `c` is read from `count_float`.
INSERT INTO lt_series VALUES
    -- 1: histograms only, in two grid buckets of nine
    (1, 0, [], arrayMap((t, c) -> (t, false, 'unknown', 0, 0., toFloat64(c), c, 0, 0., 0., [(0, c)], [], [], [], []), [96, 118], [96, 118])),
    -- 2: histograms only, in seven grid buckets of nine
    (2, 0, [], arrayMap((t, c) -> (t, false, 'unknown', 0, 0., toFloat64(c), c, 0, 0., 0., [(0, c)], [], [], [], []), [91, 97, 103, 109, 113, 119, 127], [91, 97, 103, 109, 113, 119, 127])),
    -- 3: both kinds. (95, 100] holds a float sample and a newer histogram, (100, 105] a float sample only, (115, 120] both kinds at
    --    one timestamp (the float sample wins), (120, 125] a histogram only.
    (3, 0, [(98, 1.), (104, 2.), (118, 3.)], arrayMap((t, c) -> (t, false, 'unknown', 0, 0., toFloat64(c), c, 0, 0., 0., [(0, c)], [], [], [], []), [99, 118, 123], [99, 118, 123])),
    -- 4: histograms at one timestamp. At 100 three in one row: the greatest count wins. At 110 four in four rows of three parts:
    --    the same one twice, one with a smaller count, one with a greater count, which wins.
    (4, 0, [], arrayMap((t, c) -> (t, false, 'unknown', 0, 0., toFloat64(c), c, 0, 0., 0., [(0, c)], [], [], [], []), [100, 100, 100], [5, 7, 6])),
    (4, 0, [], arrayMap((t, c) -> (t, false, 'unknown', 0, 0., toFloat64(c), c, 0, 0., 0., [(0, c)], [], [], [], []), [110], [5])),
    (4, 1, [], arrayMap((t, c) -> (t, false, 'unknown', 0, 0., toFloat64(c), c, 0, 0., 0., [(0, c)], [], [], [], []), [110], [5])),
    (4, 1, [], arrayMap((t, c) -> (t, false, 'unknown', 0, 0., toFloat64(c), c, 0, 0., 0., [(0, c)], [], [], [], []), [110], [3])),
    (4, 2, [], arrayMap((t, c) -> (t, false, 'unknown', 0, 0., toFloat64(c), c, 0, 0., 0., [(0, c)], [], [], [], []), [110], [9])),
    -- 5: float samples only
    (5, 0, [(100, 1.), (120, 2.)], []),
    -- 6: no samples
    (6, 0, [], []),
    -- 7: histograms with every element set: a float one and an integer one with custom buckets
    (7, 0, [], [(100, true, 'gauge', 3, 0.001, 12.5, 0, 0, 7.5, 1.5, [], [], [(-2, 2.5), (4, 1.5)], [(1, 2.)], []),
                (120, false, 'not_reset', -53, 0., 40., 6, 1, 0., 0., [(0, 2), (2, 3)], [], [], [], [0.5, 1., 2.5])]);

SELECT '-- values and `count_float` of the histograms';
SELECT key, r.values, arrayMap(h -> h.count_float, r.histograms)
FROM (SELECT key, timeSeriesLastToGrid(100, 130, 10, 15)(samples, histograms) AS r FROM lt_series GROUP BY key)
ORDER BY key;

SELECT '-- every field of the histograms: the float one as stored, the integer one as a float one';
SELECT r.histograms FROM (SELECT timeSeriesLastToGrid(100, 130, 10, 15)(samples, histograms) AS r FROM lt_series WHERE key = 7);

SELECT '-- only the rows of part 0 of 4, by `-If` with and without `GROUP BY`';
SELECT key, r.values, arrayMap(h -> h.count_float, r.histograms)
FROM (SELECT key, timeSeriesLastToGridIf(100, 130, 10, 15)(samples, histograms, part = 0) AS r FROM lt_series WHERE key = 4 GROUP BY key);
SELECT r.values, arrayMap(h -> h.count_float, r.histograms)
FROM (SELECT timeSeriesLastToGridIf(100, 130, 10, 15)(samples, histograms, (key = 4) AND (part = 0)) AS r FROM lt_series);

SELECT '-- the same through the states of the parts, written to a table and merged';
CREATE TABLE lt_states ENGINE = MergeTree ORDER BY (key, part) AS
SELECT key, part, timeSeriesLastToGridState(100, 130, 10, 15)(samples, histograms) AS state FROM lt_series GROUP BY key, part;

SELECT key, r.values, arrayMap(h -> h.count_float, r.histograms)
FROM (SELECT key, timeSeriesLastToGridMerge(100, 130, 10, 15)(state) AS r FROM lt_states GROUP BY key)
ORDER BY key;
SELECT r.histograms FROM (SELECT timeSeriesLastToGridMerge(100, 130, 10, 15)(state) AS r FROM lt_states WHERE key = 7);

SELECT '-- 2000 grid buckets with a histogram each: the map of the histogram grid buckets grows while they are added or merged';
-- 8: a histogram at every point of the grid 1000, 1010, ..., 20990, carrying its number.
INSERT INTO lt_series
SELECT 8, 0, [], arrayMap(i -> (1000 + 10 * i, false, 'unknown', 0, 0., toFloat64(i), i, 0, 0., 0., [(0, i), (1, 2 * i)], [], [], [], []), range(2000));

SELECT arrayMap(h -> h.count_float, r.histograms) = range(2000), arrayAll((h, i) -> h.positive_float = [(0, i), (1, 2 * i)], r.histograms, range(2000))
FROM (SELECT timeSeriesLastToGrid(1000, 20990, 10, 10)(samples, histograms) AS r FROM lt_series WHERE key = 8);

SELECT arrayMap(h -> h.count_float, r.histograms) = range(2000), arrayAll((h, i) -> h.positive_float = [(0, i), (1, 2 * i)], r.histograms, range(2000))
FROM
(
    SELECT timeSeriesLastToGridMerge(1000, 20990, 10, 10)(state) AS r
    FROM
    (
        SELECT timeSeriesLastToGridState(1000, 20990, 10, 10)(samples, arraySlice(histograms, 500 * n + 1, 500)) AS state
        FROM lt_series ARRAY JOIN range(4) AS n WHERE key = 8 GROUP BY n
    )
);

SELECT '-- histograms at one timestamp that differ in the counter reset hint only: the hint becomes unknown, whatever the order';
-- 10 and 11: `reset` twice and `not_reset` in one row, in two orders. 12 and 13: the same in three rows of three parts, in two orders.
-- 14: `reset` three times, in one row and in another part: it stays.
INSERT INTO lt_series VALUES
    (10, 0, [], arrayMap(hint -> (100, false, hint, 0, 0., 5., 5, 0, 0., 0., [(0, 5)], [], [], [], []), ['reset', 'reset', 'not_reset'])),
    (11, 0, [], arrayMap(hint -> (100, false, hint, 0, 0., 5., 5, 0, 0., 0., [(0, 5)], [], [], [], []), ['not_reset', 'reset', 'reset'])),
    (14, 0, [], arrayMap(hint -> (100, false, hint, 0, 0., 5., 5, 0, 0., 0., [(0, 5)], [], [], [], []), ['reset', 'reset'])),
    (14, 1, [], arrayMap(hint -> (100, false, hint, 0, 0., 5., 5, 0, 0., 0., [(0, 5)], [], [], [], []), ['reset']));
INSERT INTO lt_series VALUES
    (12, 0, [], arrayMap(hint -> (100, false, hint, 0, 0., 5., 5, 0, 0., 0., [(0, 5)], [], [], [], []), ['reset'])),
    (13, 0, [], arrayMap(hint -> (100, false, hint, 0, 0., 5., 5, 0, 0., 0., [(0, 5)], [], [], [], []), ['not_reset']));
INSERT INTO lt_series VALUES
    (12, 1, [], arrayMap(hint -> (100, false, hint, 0, 0., 5., 5, 0, 0., 0., [(0, 5)], [], [], [], []), ['reset'])),
    (13, 1, [], arrayMap(hint -> (100, false, hint, 0, 0., 5., 5, 0, 0., 0., [(0, 5)], [], [], [], []), ['reset']));
INSERT INTO lt_series VALUES
    (12, 2, [], arrayMap(hint -> (100, false, hint, 0, 0., 5., 5, 0, 0., 0., [(0, 5)], [], [], [], []), ['not_reset'])),
    (13, 2, [], arrayMap(hint -> (100, false, hint, 0, 0., 5., 5, 0, 0., 0., [(0, 5)], [], [], [], []), ['reset']));

SELECT key, arrayMap(h -> h.counter_reset_hint, r.histograms)
FROM (SELECT key, timeSeriesLastToGrid(100, 100, 10, 15)(samples, histograms) AS r FROM lt_series WHERE key BETWEEN 10 AND 14 GROUP BY key)
ORDER BY key
SETTINGS max_threads = 1;

SELECT key, arrayMap(h -> h.counter_reset_hint, r.histograms)
FROM (SELECT key, timeSeriesLastToGrid(100, 100, 10, 15)(samples, histograms) AS r FROM lt_series WHERE key BETWEEN 10 AND 14 GROUP BY key)
ORDER BY key
SETTINGS max_threads = 8;

SELECT key, arrayMap(h -> h.counter_reset_hint, r.histograms)
FROM
(
    SELECT key, timeSeriesLastToGridMerge(100, 100, 10, 15)(state) AS r
    FROM
    (
        SELECT key, part, timeSeriesLastToGridState(100, 100, 10, 15)(samples, histograms) AS state
        FROM lt_series WHERE key BETWEEN 12 AND 14 GROUP BY key, part ORDER BY key, part DESC
    )
    GROUP BY key
)
ORDER BY key;

SELECT '-- the bytes of the states of the float forms, which have no histogram grid buckets';
SELECT hex(timeSeriesLastToGridState(100, 130, 10, 15)(samples)) FROM lt_series WHERE key = 3;
SELECT hex(timeSeriesLastToGridState(100, 130, 10, 15)(arrayMap(s -> s.timestamp, samples), arrayMap(s -> s.value, samples))) FROM lt_series WHERE key = 3;
SELECT hex(timeSeriesLastToGridState(100, 130, 10, 15)(s.timestamp, s.value)) FROM (SELECT arrayJoin(samples) AS s FROM lt_series WHERE key = 3);
SELECT hex(timeSeriesTimestampOfLastToGridState(100, 130, 10, 15)(samples)) FROM lt_series WHERE key = 3;

SELECT '-- the bytes of a state with one histogram: the grid point 140 with the window 30 has the grid bucket (110, 140]';
CREATE TABLE lt_state_bytes (name String, bytes String) ENGINE = Memory;
INSERT INTO lt_state_bytes
WITH
    -- The float grid buckets: the version, the number of the grid buckets of the grid and of the ones with float samples.
    '0500' || '0100000000000000' || '0000000000000000' AS floats,
    -- The histogram grid buckets: the version, the number of the ones with histograms, the index of the only one.
    '0100' AS version,
    '0100000000000000' || '0000000000000000' AS grid_bucket,
    -- Its record: the number of its bytes (96), the timestamp (130), `sum` (24), `zero_threshold` (0.5), the count (13) and the
    -- count of the zero bucket (1), all four `Float64`,
    '60' AS size,
    '8200000000000000' AS timestamp,
    '0000000000003840' || '000000000000E03F' || '0000000000002A40' || '000000000000F03F' AS sum_and_counts,
    -- the numbers of the positive buckets (2), of the negative ones (1) and of the custom values (0),
    '02000000' AS num_positive,
    '01000000' || '00000000' AS num_negative_and_custom,
    -- the schema (0), the hint (`reset`) and two zero bytes,
    '00' AS schema,
    '01' AS hint,
    '0000' AS padding,
    -- the `Float64` counts of the positive buckets (5, 7) and of the negative one (1), their indexes (0, 1 and 0), and zero bytes
    -- up to a multiple of 8.
    '0000000000001440' || '0000000000001C40' || '000000000000F03F' || '00000000' || '01000000' || '00000000' || '00000000' AS arrays
SELECT name, bytes FROM
(
    SELECT arrayJoin([
        ('valid', floats || version || grid_bucket || size || timestamp || sum_and_counts || num_positive || num_negative_and_custom || schema || hint || padding || arrays),
        ('another version', floats || '0200' || grid_bucket || size || timestamp || sum_and_counts || num_positive || num_negative_and_custom || schema || hint || padding || arrays),
        ('more bytes than the record has', floats || version || grid_bucket || '68' || timestamp || sum_and_counts || num_positive || num_negative_and_custom || schema || hint || padding || arrays || '0000000000000000'),
        ('fewer bytes than the header has', floats || version || grid_bucket || '30' || timestamp || sum_and_counts || num_positive || num_negative_and_custom),
        ('more positive buckets than the record has', floats || version || grid_bucket || size || timestamp || sum_and_counts || '03000000' || num_negative_and_custom || schema || hint || padding || arrays),
        ('a timestamp outside the grid bucket', floats || version || grid_bucket || size || '6400000000000000' || sum_and_counts || num_positive || num_negative_and_custom || schema || hint || padding || arrays),
        ('an unknown hint', floats || version || grid_bucket || size || timestamp || sum_and_counts || num_positive || num_negative_and_custom || schema || '09' || padding || arrays)
    ]) AS state, state.1 AS name, state.2 AS bytes
);

-- 9: the histogram of those bytes, sent as an integer one.
INSERT INTO lt_series VALUES (9, 0, [], [(130, false, 'reset', 0, 0.5, 24., 13, 1, 0., 0., [(0, 5), (1, 7)], [(0, 1)], [], [], [])]);
SELECT hex(timeSeriesLastToGridState(140, 140, 10, 30)(samples, histograms)) = (SELECT bytes FROM lt_state_bytes WHERE name = 'valid')
FROM lt_series WHERE key = 9;

SELECT '-- the state is read back, and a damaged one is not';
CREATE TABLE lt_read_states
(
    state AggregateFunction(timeSeriesLastToGrid(140, 140, 10, 30), Array(Tuple(timestamp UInt32, value Float64)),
        Array(Tuple(timestamp UInt32, is_float Bool, counter_reset_hint Enum8('unknown' = 0, 'reset' = 1, 'not_reset' = 2, 'gauge' = 3),
            schema Int8, zero_threshold Float64, sum Float64,
            count_int Int64, zero_count_int Int64, count_float Float64, zero_count_float Float64,
            positive_int Array(Tuple(index Int32, count Int64)), negative_int Array(Tuple(index Int32, count Int64)),
            positive_float Array(Tuple(index Int32, count Float64)), negative_float Array(Tuple(index Int32, count Float64)), custom_values Array(Float64))))
)
ENGINE = Memory;

INSERT INTO lt_read_states SELECT unhex(bytes) FROM lt_state_bytes WHERE name = 'valid';
INSERT INTO lt_read_states SELECT unhex(bytes) FROM lt_state_bytes WHERE name = 'another version'; -- { serverError INCORRECT_DATA }
INSERT INTO lt_read_states SELECT unhex(bytes) FROM lt_state_bytes WHERE name = 'more bytes than the record has'; -- { serverError INCORRECT_DATA }
INSERT INTO lt_read_states SELECT unhex(bytes) FROM lt_state_bytes WHERE name = 'fewer bytes than the header has'; -- { serverError INCORRECT_DATA }
INSERT INTO lt_read_states SELECT unhex(bytes) FROM lt_state_bytes WHERE name = 'more positive buckets than the record has'; -- { serverError INCORRECT_DATA }
INSERT INTO lt_read_states SELECT unhex(bytes) FROM lt_state_bytes WHERE name = 'a timestamp outside the grid bucket'; -- { serverError INCORRECT_DATA }
INSERT INTO lt_read_states SELECT unhex(bytes) FROM lt_state_bytes WHERE name = 'an unknown hint'; -- { serverError INCORRECT_DATA }
SELECT finalizeAggregation(state).histograms FROM lt_read_states;

DROP TABLE lt_read_states;
DROP TABLE lt_state_bytes;
DROP TABLE lt_states;
DROP TABLE lt_series;
