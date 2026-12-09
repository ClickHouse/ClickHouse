-- Tests the storage of samples in chunks used by the `timeSeries*ToGrid` aggregate functions: a state keeps a sequence of
-- sorted chunks and one growing chunk (up to 256 samples), and overlapping chunks are merged while the state grows and when it is read.
-- Every case puts all samples into ONE bucket (a single grid point whose window covers everything) and must equal the
-- same functions over explicitly sorted input with unique timestamps (the largest real value wins at a duplicate timestamp).

SET allow_experimental_time_series_aggregate_functions = 1;
SET optimize_aggregation_in_order = 0;
SET max_threads = 1;

DROP VIEW IF EXISTS ts_chunks_expected;
DROP VIEW IF EXISTS ts_chunks_runs;
DROP VIEW IF EXISTS ts_chunks_run_states;
DROP TABLE IF EXISTS ts_chunks;

-- A case is 12 runs of `len` samples each. The samples arrive in the order of (run, ord).
-- The lengths go around the full size of the growing chunk (256), its half and its eighth. The patterns:
-- 0: ascending runs, each run continues the previous one;
-- 1: ascending runs, each run starts in the middle of the previous one and repeats its timestamps with other values;
-- 2: ascending runs which don't overlap and go from the latest to the earliest;
-- 3: ascending runs with the same timestamps and different values;
-- 4: as pattern 1, but the samples of a run are shuffled;
-- 5: ascending runs which interleave with each other without equal timestamps.
CREATE TABLE ts_chunks (len UInt16, pattern UInt8, run UInt8, ord UInt64, ts DateTime64(3, 'UTC'), v Float64)
ENGINE = MergeTree ORDER BY (len, pattern, run, ord);

INSERT INTO ts_chunks
SELECT len, pattern, run,
    if(pattern = 4, intHash64(len * 100000 + run * 1000 + i), i) AS ord,
    toDateTime64(1 + multiIf(
        pattern = 0, run * len + i,
        pattern = 1, run * intDiv(len + 1, 2) + i,
        pattern = 2, (11 - run) * len + i,
        pattern = 3, i,
        pattern = 4, run * intDiv(len + 1, 2) + i,
        i * 12 + run), 3, 'UTC'),
    toFloat64((i * 7 + run * 13) % 11)
FROM (SELECT arrayJoin([1, 31, 32, 127, 128, 255, 256, 257]) AS len) AS a
ARRAY JOIN range(6) AS pattern
ARRAY JOIN range(12) AS run
ARRAY JOIN range(len) AS i;

-- The expected results: the samples are sorted by timestamp, one sample per timestamp.
CREATE VIEW ts_chunks_expected AS
SELECT len, pattern, (timeSeriesRateToGrid(4000, 4000, 1, 4000)(ts, v), timeSeriesChangesToGrid(4000, 4000, 1, 4000)(ts, v)) AS r
FROM (SELECT len, pattern, ts, max(v) AS v FROM ts_chunks GROUP BY len, pattern, ts ORDER BY len, pattern, ts)
GROUP BY len, pattern;

-- The samples of every run in arrival order: an array of (ord, ts, v).
CREATE VIEW ts_chunks_runs AS
SELECT len, pattern, run, arraySort(groupArray((ord, ts, v))) AS samples
FROM ts_chunks GROUP BY len, pattern, run ORDER BY len, pattern, run;

-- One partial state per run.
CREATE VIEW ts_chunks_run_states AS
SELECT len, pattern, run,
    timeSeriesRateToGridState(4000, 4000, 1, 4000)(ts, v) AS rate_state,
    timeSeriesChangesToGridState(4000, 4000, 1, 4000)(ts, v) AS changes_state
FROM ts_chunks GROUP BY len, pattern, run ORDER BY len, pattern, run;

SELECT 'samples', count() FROM ts_chunks;
SELECT 'cases', count() FROM ts_chunks_expected;

-- Every query below prints how many cases give the expected results, and the number of cases.

-- One row at a time in arrival order: the growing chunk becomes a sorted chunk when it is full or when a sample can't continue it.
SELECT 'scalar add, one thread', countIf(a.r = e.r), count()
FROM (SELECT len, pattern, (timeSeriesRateToGrid(4000, 4000, 1, 4000)(ts, v), timeSeriesChangesToGrid(4000, 4000, 1, 4000)(ts, v)) AS r
      FROM ts_chunks GROUP BY len, pattern) AS a
INNER JOIN ts_chunks_expected AS e USING (len, pattern);

-- Every thread builds states from its own blocks, and the states are merged in memory, so they share sorted chunks.
SELECT 'scalar add, parallel, small blocks', countIf(a.r = e.r), count()
FROM (SELECT len, pattern, (timeSeriesRateToGrid(4000, 4000, 1, 4000)(ts, v), timeSeriesChangesToGrid(4000, 4000, 1, 4000)(ts, v)) AS r
      FROM ts_chunks GROUP BY len, pattern
      SETTINGS max_threads = 4, max_block_size = 100, group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1) AS a
INNER JOIN ts_chunks_expected AS e USING (len, pattern);

-- Array arguments, one array per run: a long ascending array which can't continue the growing chunk makes sorted chunks at once.
SELECT 'addMany, one array per run', countIf(a.r = e.r), count()
FROM (SELECT len, pattern, (timeSeriesRateToGrid(4000, 4000, 1, 4000)(samples.2, samples.3), timeSeriesChangesToGrid(4000, 4000, 1, 4000)(samples.2, samples.3)) AS r
      FROM ts_chunks_runs GROUP BY len, pattern) AS a
INNER JOIN ts_chunks_expected AS e USING (len, pattern);

-- Short arrays: every call adds a few samples to the growing chunk.
SELECT 'addMany, arrays of 7 samples', countIf(a.r = e.r), count()
FROM (SELECT len, pattern, (timeSeriesRateToGrid(4000, 4000, 1, 4000)(piece.2, piece.3), timeSeriesChangesToGrid(4000, 4000, 1, 4000)(piece.2, piece.3)) AS r
      FROM (SELECT len, pattern, arrayJoin(arrayMap(i -> arraySlice(samples, i * 7 + 1, 7), range(intDiv(length(samples) + 6, 7)))) AS piece FROM ts_chunks_runs)
      GROUP BY len, pattern) AS a
INNER JOIN ts_chunks_expected AS e USING (len, pattern);

-- One array holding all the runs of a case.
SELECT 'addMany, one array per case', countIf(a.r = e.r), count()
FROM (SELECT len, pattern, (timeSeriesRateToGrid(4000, 4000, 1, 4000)(samples.2, samples.3), timeSeriesChangesToGrid(4000, 4000, 1, 4000)(samples.2, samples.3)) AS r
      FROM (SELECT len, pattern, arrayFlatten(arrayMap(x -> x.2, arraySort(groupArray((run, samples))))) AS samples FROM ts_chunks_runs GROUP BY len, pattern)
      GROUP BY len, pattern) AS a
INNER JOIN ts_chunks_expected AS e USING (len, pattern);

-- The partial states of the runs are merged from the first run to the last one and in the opposite order.
-- The sorted chunks of the merged states are only put in order if they don't overlap, and are merged otherwise.
SELECT 'merge of partial states, ascending', countIf(a.r = e.r), count()
FROM (SELECT len, pattern, (timeSeriesRateToGridMerge(4000, 4000, 1, 4000)(rate_state), timeSeriesChangesToGridMerge(4000, 4000, 1, 4000)(changes_state)) AS r
      FROM ts_chunks_run_states GROUP BY len, pattern) AS a
INNER JOIN ts_chunks_expected AS e USING (len, pattern);

SELECT 'merge of partial states, descending', countIf(a.r = e.r), count()
FROM (SELECT len, pattern, (timeSeriesRateToGridMerge(4000, 4000, 1, 4000)(rate_state), timeSeriesChangesToGridMerge(4000, 4000, 1, 4000)(changes_state)) AS r
      FROM (SELECT * FROM ts_chunks_run_states ORDER BY len, pattern, run DESC) GROUP BY len, pattern) AS a
INNER JOIN ts_chunks_expected AS e USING (len, pattern);

-- The state of a whole case is serialized while it is still unsorted in memory, so `serialize` writes a sorted copy.
SELECT 'serialization of a whole state', countIf(a.r = e.r), count()
FROM (SELECT len, pattern,
          (finalizeAggregation(CAST(CAST(timeSeriesRateToGridState(4000, 4000, 1, 4000)(ts, v) AS String) AS AggregateFunction(timeSeriesRateToGrid(4000, 4000, 1, 4000), DateTime64(3, 'UTC'), Float64))),
           finalizeAggregation(CAST(CAST(timeSeriesChangesToGridState(4000, 4000, 1, 4000)(ts, v) AS String) AS AggregateFunction(timeSeriesChangesToGrid(4000, 4000, 1, 4000), DateTime64(3, 'UTC'), Float64)))) AS r
      FROM ts_chunks GROUP BY len, pattern) AS a
INNER JOIN ts_chunks_expected AS e USING (len, pattern);

-- The state of every run is serialized and read twice, so all the chunks of the merged states overlap and are merged.
SELECT 'merge of deserialized states', countIf(a.r = e.r), count()
FROM (SELECT len, pattern,
          (timeSeriesRateToGridMerge(4000, 4000, 1, 4000)(CAST(CAST(rate_state AS String) AS AggregateFunction(timeSeriesRateToGrid(4000, 4000, 1, 4000), DateTime64(3, 'UTC'), Float64))),
           timeSeriesChangesToGridMerge(4000, 4000, 1, 4000)(CAST(CAST(changes_state AS String) AS AggregateFunction(timeSeriesChangesToGrid(4000, 4000, 1, 4000), DateTime64(3, 'UTC'), Float64)))) AS r
      FROM ts_chunks_run_states ARRAY JOIN range(2) AS copy GROUP BY len, pattern) AS a
INNER JOIN ts_chunks_expected AS e USING (len, pattern);

DROP VIEW ts_chunks_run_states;
DROP VIEW ts_chunks_runs;
DROP VIEW ts_chunks_expected;
DROP TABLE ts_chunks;
