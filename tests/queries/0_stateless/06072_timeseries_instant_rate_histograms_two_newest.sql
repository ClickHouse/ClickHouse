-- `timeSeriesInstantRateToGrid(samples, histograms)` and `timeSeriesInstantDeltaToGrid(samples, histograms)` keep the two newest
-- native histograms of a grid bucket, whatever the order the samples come in. Whether the newer of two samples is a counter reset
-- is detected from the counts; the counter reset hints of the samples are not used.
-- The grid is 130, 140, 150 with the window 30: the grid buckets are (100, 110], (110, 120], (120, 130], (130, 140], (140, 150].

SET enable_time_series_aggregate_functions = 1;

DROP TABLE IF EXISTS irate_series;
DROP TABLE IF EXISTS irate_states;

-- A sample is given as (timestamp, counter reset hint, count); its sum is twice its count. The samples of 1 have their timestamps
-- for the counts, so the counts grow and `irate` is (1, 2).
CREATE TABLE irate_series ENGINE = MergeTree ORDER BY (key, part) AS
SELECT key, part, CAST([], 'Array(Tuple(timestamp UInt32, value Float64))') AS samples,
    CAST(arrayMap(p -> (p.1, false, p.2, 0, 0., 2. * p.3, p.3, 0, 0., 0., [(0, p.3 - 6), (1, 6)], [], [], [], []), points)
        AS Array(Tuple(timestamp UInt32, is_float Bool, counter_reset_hint Enum8('unknown' = 0, 'reset' = 1, 'not_reset' = 2, 'gauge' = 3),
            schema Int8, zero_threshold Float64, sum Float64,
            count_int Int64, zero_count_int Int64, count_float Float64, zero_count_float Float64,
            positive_int Array(Tuple(index Int32, count Int64)), negative_int Array(Tuple(index Int32, count Int64)),
            positive_float Array(Tuple(index Int32, count Float64)), negative_float Array(Tuple(index Int32, count Float64)),
            custom_values Array(Float64)))) AS histograms
FROM values('key UInt8, part UInt8, points Array(Tuple(UInt32, String, Int64))',
    -- 1: one row with four samples in (110, 120], one in (120, 130] and five in (130, 140]. The hints `reset` of the samples at 122
    --    and 139 are not used: the counts grow.
    (1, 0, [(112, 'unknown', 112), (114, 'not_reset', 114), (116, 'not_reset', 116), (118, 'not_reset', 118), (122, 'reset', 122),
            (131, 'not_reset', 131), (133, 'not_reset', 133), (135, 'not_reset', 135), (137, 'not_reset', 137), (139, 'reset', 139)]),
    -- 2: the samples of 1 in a row each, the newest first
    (2, 0, [(139, 'reset', 139)]), (2, 1, [(137, 'not_reset', 137)]), (2, 2, [(135, 'not_reset', 135)]),
    (2, 3, [(133, 'not_reset', 133)]), (2, 4, [(131, 'not_reset', 131)]), (2, 5, [(122, 'reset', 122)]),
    (2, 6, [(118, 'not_reset', 118)]), (2, 7, [(116, 'not_reset', 116)]), (2, 8, [(114, 'not_reset', 114)]),
    (2, 9, [(112, 'unknown', 112)]),
    -- 3: the row of 1, and another sample at 118, which loses to the one of the row
    (3, 0, [(112, 'unknown', 112), (114, 'not_reset', 114), (116, 'not_reset', 116), (118, 'not_reset', 118), (122, 'reset', 122),
            (131, 'not_reset', 131), (133, 'not_reset', 133), (135, 'not_reset', 135), (137, 'not_reset', 137), (139, 'reset', 139)]),
    (3, 1, [(118, 'unknown', 117)]),
    -- 4: the same, the other sample at 118 wins
    (4, 0, [(118, 'unknown', 120)]),
    (4, 1, [(112, 'unknown', 112), (114, 'not_reset', 114), (116, 'not_reset', 116), (118, 'not_reset', 118), (122, 'reset', 122),
            (131, 'not_reset', 131), (133, 'not_reset', 133), (135, 'not_reset', 135), (137, 'not_reset', 137), (139, 'reset', 139)]),
    -- 5: the samples of 1 in rows of two, the newest row first
    (5, 0, [(137, 'not_reset', 137), (139, 'reset', 139)]), (5, 1, [(133, 'not_reset', 133), (135, 'not_reset', 135)]),
    (5, 2, [(122, 'reset', 122), (131, 'not_reset', 131)]), (5, 3, [(116, 'not_reset', 116), (118, 'not_reset', 118)]),
    (5, 4, [(112, 'unknown', 112), (114, 'not_reset', 114)]),
    -- 6: two samples at 139 in two rows: the one with the greater count stays
    (6, 0, [(135, 'unknown', 135), (137, 'not_reset', 137), (139, 'reset', 139)]),
    (6, 1, [(139, 'unknown', 150)]),
    -- 7: the rows of 6 in the other order
    (7, 0, [(139, 'unknown', 150)]),
    (7, 1, [(135, 'unknown', 135), (137, 'not_reset', 137), (139, 'reset', 139)]),
    -- 8: a row out of time order: the samples at 137 and 139 are the two newest ones
    (8, 0, [(139, 'reset', 139), (131, 'reset', 131), (137, 'reset', 137), (135, 'reset', 135), (133, 'reset', 133)]),
    -- 9: the count falls at 139, a counter reset for `irate` whatever its hint says: the newer sample over the two seconds
    (9, 0, [(135, 'unknown', 135), (137, 'not_reset', 137), (139, 'not_reset', 100)]));

SELECT '-- irate and idelta at 130, 140, 150: (count, sum) of the result';
SELECT key, arrayMap(h -> (h.count_float, h.sum), irate.histograms), arrayMap(h -> (h.count_float, h.sum), idelta.histograms)
FROM
(
    SELECT key,
        timeSeriesInstantRateToGrid(130, 150, 10, 30)(samples, histograms) AS irate,
        timeSeriesInstantDeltaToGrid(130, 150, 10, 30)(samples, histograms) AS idelta
    FROM irate_series GROUP BY key
)
ORDER BY key;

SELECT '-- the same through the states of the rows, written to a table and merged';
CREATE TABLE irate_states ENGINE = MergeTree ORDER BY (key, part) AS
SELECT key, part,
    timeSeriesInstantRateToGridState(130, 150, 10, 30)(samples, histograms) AS irate,
    timeSeriesInstantDeltaToGridState(130, 150, 10, 30)(samples, histograms) AS idelta
FROM irate_series GROUP BY key, part;

SELECT key, arrayMap(h -> (h.count_float, h.sum), irate.histograms), arrayMap(h -> (h.count_float, h.sum), idelta.histograms)
FROM
(
    SELECT key,
        timeSeriesInstantRateToGridMerge(130, 150, 10, 30)(irate) AS irate,
        timeSeriesInstantDeltaToGridMerge(130, 150, 10, 30)(idelta) AS idelta
    FROM irate_states GROUP BY key
)
ORDER BY key;

SELECT '-- a grid bucket keeps two samples: the state of the ten samples of 1 is as long as the state of the five that stay';
SELECT
    (SELECT length(hex(timeSeriesInstantRateToGridState(130, 150, 10, 30)(samples, histograms))) FROM irate_series WHERE key = 1)
    = (SELECT length(hex(timeSeriesInstantRateToGridState(130, 150, 10, 30)(samples,
           arrayFilter(h -> h.timestamp IN (116, 118, 122, 137, 139), histograms))))
       FROM irate_series WHERE key = 1);

SELECT '-- the samples that stay do not depend on the order of the rows: the states of 6 and 7 are the same';
SELECT
    (SELECT hex(timeSeriesInstantRateToGridState(130, 150, 10, 30)(samples, histograms)) FROM (SELECT * FROM irate_series WHERE key = 6 ORDER BY part))
    = (SELECT hex(timeSeriesInstantRateToGridState(130, 150, 10, 30)(samples, histograms)) FROM (SELECT * FROM irate_series WHERE key = 7 ORDER BY part));

DROP TABLE irate_states;
DROP TABLE irate_series;
