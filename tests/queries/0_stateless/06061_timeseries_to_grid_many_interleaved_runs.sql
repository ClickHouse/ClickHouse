-- 5000 sorted runs of 40 samples each, which interleave sample by sample in timeSeries*ToGrid states: the chunks made from them
-- overlap everywhere and are merged while a state grows and when it is read, also after merging thread states.

SET enable_time_series_aggregate_functions = 1;

WITH (SELECT sum(cityHash64(c, r)) FROM (SELECT number % 2 AS c, timeSeriesRateToGrid(0, 200000, 1000, 3000)(toDateTime64(number, 3, 'UTC'), (number % 997)::Float64) AS r FROM numbers(200000) GROUP BY c) SETTINGS max_threads = 1) AS expected
SELECT
    (SELECT sum(cityHash64(c, r)) FROM (SELECT t % 2 AS c, timeSeriesRateToGrid(0, 200000, 1000, 3000)(toDateTime64(t, 3, 'UTC'), (t % 997)::Float64) AS r FROM (SELECT (number % 40) * 5000 + intDiv(number, 40) AS t FROM numbers(200000)) GROUP BY c) SETTINGS max_threads = 1) = expected,
    (SELECT sum(cityHash64(c, r)) FROM (SELECT t % 2 AS c, timeSeriesRateToGrid(0, 200000, 1000, 3000)(toDateTime64(t, 3, 'UTC'), (t % 997)::Float64) AS r FROM (SELECT (number % 40) * 5000 + intDiv(number, 40) AS t FROM numbers_mt(200000)) GROUP BY c) SETTINGS max_threads = 2, max_block_size = 100000) = expected;
