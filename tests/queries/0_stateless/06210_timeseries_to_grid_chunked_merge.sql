-- One state of a `timeSeries*ToGrid` function gets more samples in overlapping sorted runs than are merged into one chunk,
-- so the runs are merged into a list of chunks. The result must be the same as for the same samples in ascending order.
-- The first five scenarios feed the runs in one thread, block by block, in the order written. The block size is fixed,
-- because it decides where the chunks of a run begin, and so which chunks overlap.
--   four runs: the runs interleave sample by sample.
--   forty runs: more runs, so overlapping chunks are merged many times while the state grows.
--   equal timestamps: two pairs of runs with the same timestamps and different values, so the greater value must be kept.
--   overlapping ends: each run begins in the middle of the previous one, so the chunks at the ends overlap with nothing.
--   merged chunk: sixteen runs are merged into one big chunk while the state grows, then sixteen more runs overlap it.
--   thread states: the four runs are read by four threads, and their states are merged.

SET enable_time_series_aggregate_functions = 1;

SELECT '-- four runs';
SELECT
    (SELECT cityHash64(timeSeriesRateToGrid(0, 400000, 1000, 3000)(ts, v), timeSeriesChangesToGrid(0, 400000, 1000, 3000)(ts, v)) FROM (SELECT toDateTime64(t, 3, 'UTC') AS ts, (t % 997)::Float64 AS v FROM (SELECT (number % 100000) * 4 + intDiv(number, 100000) AS t FROM numbers(400000))) SETTINGS max_threads = 1, max_block_size = 30011)
    = (SELECT cityHash64(timeSeriesRateToGrid(0, 400000, 1000, 3000)(ts, v), timeSeriesChangesToGrid(0, 400000, 1000, 3000)(ts, v)) FROM (SELECT toDateTime64(number, 3, 'UTC') AS ts, (number % 997)::Float64 AS v FROM numbers(400000)) SETTINGS max_threads = 1);

SELECT '-- forty runs';
SELECT
    (SELECT cityHash64(timeSeriesRateToGrid(0, 400000, 1000, 3000)(ts, v), timeSeriesChangesToGrid(0, 400000, 1000, 3000)(ts, v)) FROM (SELECT toDateTime64(t, 3, 'UTC') AS ts, (t % 997)::Float64 AS v FROM (SELECT (number % 10000) * 40 + intDiv(number, 10000) AS t FROM numbers(400000))) SETTINGS max_threads = 1, max_block_size = 30011)
    = (SELECT cityHash64(timeSeriesRateToGrid(0, 400000, 1000, 3000)(ts, v), timeSeriesChangesToGrid(0, 400000, 1000, 3000)(ts, v)) FROM (SELECT toDateTime64(number, 3, 'UTC') AS ts, (number % 997)::Float64 AS v FROM numbers(400000)) SETTINGS max_threads = 1);

-- Run `r` adds `r` to the value, so of the runs 0 and 2 the value of run 2 is kept, and of the runs 1 and 3 the value of run 3.
SELECT '-- equal timestamps';
SELECT
    (SELECT cityHash64(timeSeriesRateToGrid(0, 400000, 1000, 3000)(ts, v), timeSeriesChangesToGrid(0, 400000, 1000, 3000)(ts, v)) FROM (SELECT toDateTime64(t, 3, 'UTC') AS ts, (t % 997 + r)::Float64 AS v FROM (SELECT intDiv(number, 100000) AS r, (number % 100000) * 2 + r % 2 AS t FROM numbers(400000))) SETTINGS max_threads = 1, max_block_size = 30011)
    = (SELECT cityHash64(timeSeriesRateToGrid(0, 400000, 1000, 3000)(ts, v), timeSeriesChangesToGrid(0, 400000, 1000, 3000)(ts, v)) FROM (SELECT toDateTime64(number, 3, 'UTC') AS ts, (number % 997 + 2 + number % 2)::Float64 AS v FROM numbers(200000)) SETTINGS max_threads = 1);

SELECT '-- overlapping ends';
SELECT
    (SELECT cityHash64(timeSeriesRateToGrid(0, 400000, 1000, 3000)(ts, v), timeSeriesChangesToGrid(0, 400000, 1000, 3000)(ts, v)) FROM (SELECT toDateTime64(t, 3, 'UTC') AS ts, (t % 997)::Float64 AS v FROM (SELECT intDiv(number, 100000) * 20000 + number % 100000 AS t FROM numbers(400000))) SETTINGS max_threads = 1, max_block_size = 30011)
    = (SELECT cityHash64(timeSeriesRateToGrid(0, 400000, 1000, 3000)(ts, v), timeSeriesChangesToGrid(0, 400000, 1000, 3000)(ts, v)) FROM (SELECT toDateTime64(number, 3, 'UTC') AS ts, (number % 997)::Float64 AS v FROM numbers(160000)) SETTINGS max_threads = 1);

-- Every block is one run of 4096 samples. The first 16 runs are in ascending order and fill the array of chunks. The next 16 runs
-- interleave, and are merged into one chunk of 65536 samples when the array is full. The last 16 runs overlap half of that chunk.
SELECT '-- merged chunk';
SELECT
    (SELECT cityHash64(timeSeriesRateToGrid(0, 400000, 1000, 3000)(ts, v), timeSeriesChangesToGrid(0, 400000, 1000, 3000)(ts, v)) FROM (SELECT toDateTime64(t, 3, 'UTC') AS ts, (t % 997)::Float64 AS v FROM (SELECT intDiv(number, 4096) AS r, multiIf(r < 16, number, r < 32, 100000 + 16 * (number % 4096) + r % 16, 132768 + 16 * (number % 4096) + r % 16) AS t FROM numbers(196608))) SETTINGS max_threads = 1, max_block_size = 4096)
    = (SELECT cityHash64(timeSeriesRateToGrid(0, 400000, 1000, 3000)(ts, v), timeSeriesChangesToGrid(0, 400000, 1000, 3000)(ts, v)) FROM (SELECT toDateTime64(t, 3, 'UTC') AS ts, (t % 997)::Float64 AS v FROM (SELECT if(number < 65536, number, number + 34464) AS t FROM numbers(163840))) SETTINGS max_threads = 1);

SELECT '-- thread states';
SELECT
    (SELECT cityHash64(timeSeriesRateToGrid(0, 400000, 1000, 3000)(ts, v), timeSeriesChangesToGrid(0, 400000, 1000, 3000)(ts, v)) FROM (SELECT toDateTime64(t, 3, 'UTC') AS ts, (t % 997)::Float64 AS v FROM (SELECT (number % 100000) * 4 + intDiv(number, 100000) AS t FROM numbers_mt(400000))) SETTINGS max_threads = 4, max_block_size = 30011)
    = (SELECT cityHash64(timeSeriesRateToGrid(0, 400000, 1000, 3000)(ts, v), timeSeriesChangesToGrid(0, 400000, 1000, 3000)(ts, v)) FROM (SELECT toDateTime64(number, 3, 'UTC') AS ts, (number % 997)::Float64 AS v FROM numbers(400000)) SETTINGS max_threads = 1);
