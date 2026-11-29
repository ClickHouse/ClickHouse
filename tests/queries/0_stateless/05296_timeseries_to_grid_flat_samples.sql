-- timeSeriesRateToGrid, timeSeriesIncreaseToGrid and timeSeriesDeltaToGrid keep all samples of a state in one sorted buffer.
-- Out-of-order adds, repeated samples and parallel merges must give the same results as sorted unique input, whether the
-- windows overlap, split a step or leave gaps between them.

SET enable_time_series_aggregate_functions = 1;

DROP TABLE IF EXISTS ts_flat;
CREATE TABLE ts_flat (k UInt32, ts DateTime64(3, 'UTC'), v Float64) ENGINE = MergeTree ORDER BY k;
-- 47 samples 7 seconds apart over [75, 397], a counter with resets.
INSERT INTO ts_flat SELECT number, toDateTime64(75 + 7 * number, 3, 'UTC'), ((number * 3) % 50)::Float64 FROM numbers(47);

-- Window 60 has one bucket per step, window 50 splits every step, window 10 leaves gaps between the windows.
SELECT 'baseline:';
SELECT
    timeSeriesRateToGrid(100, 400, 20, 60)(ts, v),
    timeSeriesIncreaseToGrid(100, 400, 20, 50)(ts, v),
    timeSeriesDeltaToGrid(100, 400, 20, 10)(ts, v)
FROM (SELECT * FROM ts_flat ORDER BY k)
SETTINGS max_threads = 1
FORMAT Vertical;

SELECT 'reversed rows (1 1 1):';
SELECT
    timeSeriesRateToGrid(100, 400, 20, 60)(ts, v) = (SELECT timeSeriesRateToGrid(100, 400, 20, 60)(ts, v) FROM ts_flat),
    timeSeriesIncreaseToGrid(100, 400, 20, 50)(ts, v) = (SELECT timeSeriesIncreaseToGrid(100, 400, 20, 50)(ts, v) FROM ts_flat),
    timeSeriesDeltaToGrid(100, 400, 20, 10)(ts, v) = (SELECT timeSeriesDeltaToGrid(100, 400, 20, 10)(ts, v) FROM ts_flat)
FROM (SELECT * FROM ts_flat ORDER BY k DESC)
SETTINGS max_threads = 1;

-- 2000 partial states merged newest first, in a shuffled order and interleaved must match one pass over the samples.
SELECT 'many merged states (1 1 1):';
WITH (SELECT timeSeriesRateToGrid(0, 20000, 100, 300)(toDateTime64(number, 3, 'UTC'), (number % 1000)::Float64) FROM numbers(20000)) AS expected
SELECT
    (SELECT timeSeriesRateToGridMerge(0, 20000, 100, 300)(s) FROM (SELECT intDiv(number, 10) AS c, timeSeriesRateToGridState(0, 20000, 100, 300)(toDateTime64(number, 3, 'UTC'), (number % 1000)::Float64) AS s FROM numbers(20000) GROUP BY c ORDER BY c DESC)) = expected,
    (SELECT timeSeriesRateToGridMerge(0, 20000, 100, 300)(s) FROM (SELECT intDiv(number, 10) AS c, timeSeriesRateToGridState(0, 20000, 100, 300)(toDateTime64(number, 3, 'UTC'), (number % 1000)::Float64) AS s FROM numbers(20000) GROUP BY c ORDER BY cityHash64(c))) = expected,
    (SELECT timeSeriesRateToGridMerge(0, 20000, 100, 300)(s) FROM (SELECT number % 2000 AS c, timeSeriesRateToGridState(0, 20000, 100, 300)(toDateTime64(number, 3, 'UTC'), (number % 1000)::Float64) AS s FROM numbers(20000) GROUP BY c ORDER BY c DESC)) = expected
SETTINGS max_threads = 1;

-- A state with more samples than are reserved before reading grows while it is read.
SELECT 'serialized big state (1):';
SELECT finalizeAggregation(CAST(CAST(timeSeriesRateToGridState(0, 70000, 1000, 1000)(toDateTime64(number, 3, 'UTC'), number::Float64) AS String) AS AggregateFunction(timeSeriesRateToGrid(0, 70000, 1000, 1000), DateTime64(3, 'UTC'), Float64)))
    = timeSeriesRateToGrid(0, 70000, 1000, 1000)(toDateTime64(number, 3, 'UTC'), number::Float64)
FROM numbers(70000);

-- The same series sent a thousand times, through the block path and the per-row path (-If), keeps only the distinct timestamps in memory.
SELECT 'repeated series (1 1):';
SELECT
    (SELECT timeSeriesRateToGrid(1000, 5100, 1, 60)(toDateTime(1000 + number % 4095), toFloat64(number % 4095)) FROM numbers(4095 * 1000))
        = (SELECT timeSeriesRateToGrid(1000, 5100, 1, 60)(toDateTime(1000 + number), toFloat64(number)) FROM numbers(4095)),
    (SELECT timeSeriesRateToGridIf(1000, 5100, 1, 60)(toDateTime(1000 + number % 4095), toFloat64(number % 4095), 1) FROM numbers(4095 * 1000))
        = (SELECT timeSeriesRateToGrid(1000, 5100, 1, 60)(toDateTime(1000 + number), toFloat64(number)) FROM numbers(4095))
SETTINGS max_threads = 1, max_memory_usage = 20000000;

-- A serialized sample moved into the gap between two windows (105 with step 20 and window 10) belongs to no bucket and is ignored.
SELECT 'sample in a gap:';
SELECT finalizeAggregation(CAST(substring(s, 1, 18) || unhex('289A010000000000') || substring(s, 27) AS AggregateFunction(timeSeriesRateToGrid(100, 400, 20, 10), DateTime64(3, 'UTC'), Float64)))
FROM (SELECT CAST(timeSeriesRateToGridState(100, 400, 20, 10)(toDateTime64(100, 3, 'UTC'), 1.) AS String) AS s);

-- A dense burst in two buckets of a wide grid: the sliding aggregator must not reserve space for every sample.
SELECT 'dense burst under a memory limit:';
SELECT timeSeriesSumToGrid(100000, 100001, 1, 100000)(fromUnixTimestamp64Micro(100000000000 + number), 1.)
FROM numbers(100000)
SETTINGS max_threads = 1, max_memory_usage = 8000000;

-- A parallel GROUP BY merges the thread states of every key into one buffer; the merged states serialize like the single-threaded ones.
SELECT 'parallel GROUP BY (1 1):';
WITH
    (SELECT sum(cityHash64(c, r)) FROM (SELECT number % 10 AS c, timeSeriesRateToGrid(0, 100000, 100, 300)(toDateTime64(intDiv(number, 10), 3, 'UTC'), (number % 1000)::Float64) AS r FROM numbers(1000000) GROUP BY c) SETTINGS max_threads = 1) AS interleaved
SELECT
    (SELECT sum(cityHash64(c, r)) FROM (SELECT number % 10 AS c, timeSeriesRateToGrid(0, 100000, 100, 300)(toDateTime64(intDiv(number, 10), 3, 'UTC'), (number % 1000)::Float64) AS r FROM numbers_mt(1000000) GROUP BY c) SETTINGS max_threads = 8, max_block_size = 1000) = interleaved,
    (SELECT sum(cityHash64(c, hex(CAST(s AS String)))) FROM (SELECT number % 3 AS c, timeSeriesDeltaToGridState(0, 5000, 10, 30)(toDateTime64(intDiv(number, 30) % 5000, 3, 'UTC'), ((number * 7) % 1000)::Float64) AS s FROM numbers_mt(1000000) GROUP BY c) SETTINGS max_threads = 8, max_block_size = 1000)
        = (SELECT sum(cityHash64(c, hex(CAST(s AS String)))) FROM (SELECT number % 3 AS c, timeSeriesDeltaToGridState(0, 5000, 10, 30)(toDateTime64(intDiv(number, 30) % 5000, 3, 'UTC'), ((number * 7) % 1000)::Float64) AS s FROM numbers(1000000) GROUP BY c) SETTINGS max_threads = 1);

DROP TABLE ts_flat;
