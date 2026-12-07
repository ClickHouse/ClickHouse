-- Tags: distributed

-- Tests the storage of samples in chunks used by the `timeSeries*ToGrid` aggregate functions: a state keeps a sequence of
-- sorted chunks and one growing chunk (up to 256 samples), and overlapping chunks are merged while the state grows and when it is read.
-- Every case puts all samples into ONE bucket (a single grid point whose window covers everything) and must equal the
-- same functions over explicitly sorted input with unique timestamps (the largest real value wins at a duplicate timestamp).

SET allow_experimental_time_series_aggregate_functions = 1;
SET optimize_aggregation_in_order = 0;

DROP TABLE IF EXISTS ts_chunks;
DROP TABLE IF EXISTS ts_chunks_sorted;
DROP VIEW IF EXISTS ts_chunks_expected;
DROP TABLE IF EXISTS ts_chunks_states;

-- A case is 12 runs of `len` samples each. The samples arrive in the order of (run, ord).
-- The lengths go around the full size of the growing chunk (256), its half and its quarter. The patterns:
-- 0: ascending runs, each run continues the previous one;
-- 1: ascending runs, each run starts in the middle of the previous one and repeats its timestamps with other values;
-- 2: ascending runs which don't overlap and go from the latest to the earliest;
-- 3: ascending runs with the same timestamps and different values;
-- 4: as pattern 1, but the samples of a run are shuffled;
-- 5: ascending runs which interleave with each other without equal timestamps.
CREATE TABLE ts_chunks (len UInt16, pattern UInt8, run UInt8, ord UInt64, ts DateTime64(3, 'UTC'), v Float64)
ENGINE = MergeTree ORDER BY (len, pattern, run, ord);
CREATE TABLE ts_chunks_sorted (len UInt16, pattern UInt8, ts DateTime64(3, 'UTC'), v Float64) ENGINE = MergeTree ORDER BY (len, pattern, ts);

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
FROM (SELECT arrayJoin([1, 7, 31, 32, 33, 63, 64, 65, 100, 127, 128, 129, 200, 255, 256, 257]) AS len) AS a
ARRAY JOIN range(6) AS pattern
ARRAY JOIN range(12) AS run
ARRAY JOIN range(len) AS i;

SELECT 'samples (125856):';
SELECT count() FROM ts_chunks;

-- The reference input: sorted by timestamp, one sample per timestamp.
INSERT INTO ts_chunks_sorted SELECT len, pattern, ts, max(v) FROM ts_chunks GROUP BY len, pattern, ts;

CREATE VIEW ts_chunks_expected AS
SELECT
    len, pattern,
    (timeSeriesRateToGrid(4000, 4000, 1, 4000)(ts, v),
     timeSeriesChangesToGrid(4000, 4000, 1, 4000)(ts, v),
     timeSeriesLastToGrid(4000, 4000, 1, 4000)(ts, v),
     timeSeriesResetsToGrid(4000, 4000, 1, 4000)(ts, v)) AS r
FROM ts_chunks_sorted
GROUP BY len, pattern
SETTINGS max_threads = 1;

SELECT 'cases (96):';
SELECT count() FROM ts_chunks_expected;

-- Scalar adds, one row at a time in arrival order: the growing chunk is copied to sorted chunks when it is full
-- or when a sample can't continue it.
SELECT 'scalar add, one thread (96 96):';
SELECT countIf(a.r = e.r), count()
FROM
(
    SELECT
        len, pattern,
        (timeSeriesRateToGrid(4000, 4000, 1, 4000)(ts, v),
         timeSeriesChangesToGrid(4000, 4000, 1, 4000)(ts, v),
         timeSeriesLastToGrid(4000, 4000, 1, 4000)(ts, v),
         timeSeriesResetsToGrid(4000, 4000, 1, 4000)(ts, v)) AS r
    FROM ts_chunks
    GROUP BY len, pattern
    SETTINGS max_threads = 1
) AS a
INNER JOIN ts_chunks_expected AS e USING (len, pattern);

-- Every thread builds states from its own blocks, and the states are merged in memory, so they share sorted chunks.
SELECT 'scalar add, parallel, small blocks (96 96):';
SELECT countIf(a.r = e.r), count()
FROM
(
    SELECT
        len, pattern,
        (timeSeriesRateToGrid(4000, 4000, 1, 4000)(ts, v),
         timeSeriesChangesToGrid(4000, 4000, 1, 4000)(ts, v),
         timeSeriesLastToGrid(4000, 4000, 1, 4000)(ts, v),
         timeSeriesResetsToGrid(4000, 4000, 1, 4000)(ts, v)) AS r
    FROM ts_chunks
    GROUP BY len, pattern
    SETTINGS max_threads = 4, max_block_size = 7, group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1
) AS a
INNER JOIN ts_chunks_expected AS e USING (len, pattern);

-- `addMany` with array arguments, one array per run: a long ascending array which can't continue the growing chunk
-- makes sorted chunks at once.
SELECT 'addMany, one array per run (96 96):';
SELECT countIf(a.r = e.r), count()
FROM
(
    SELECT
        len, pattern,
        (timeSeriesRateToGrid(4000, 4000, 1, 4000)(tss, vs),
         timeSeriesChangesToGrid(4000, 4000, 1, 4000)(tss, vs),
         timeSeriesLastToGrid(4000, 4000, 1, 4000)(tss, vs),
         timeSeriesResetsToGrid(4000, 4000, 1, 4000)(tss, vs)) AS r
    FROM
    (
        SELECT len, pattern, run, groupArray(ts) AS tss, groupArray(v) AS vs
        FROM (SELECT len, pattern, run, ts, v FROM ts_chunks ORDER BY len, pattern, run, ord)
        GROUP BY len, pattern, run
        ORDER BY len, pattern, run
        SETTINGS max_threads = 1
    )
    GROUP BY len, pattern
    SETTINGS max_threads = 1
) AS a
INNER JOIN ts_chunks_expected AS e USING (len, pattern);

SELECT 'addMany, one array per run, the last run first (96 96):';
SELECT countIf(a.r = e.r), count()
FROM
(
    SELECT
        len, pattern,
        (timeSeriesRateToGrid(4000, 4000, 1, 4000)(tss, vs),
         timeSeriesChangesToGrid(4000, 4000, 1, 4000)(tss, vs),
         timeSeriesLastToGrid(4000, 4000, 1, 4000)(tss, vs),
         timeSeriesResetsToGrid(4000, 4000, 1, 4000)(tss, vs)) AS r
    FROM
    (
        SELECT len, pattern, run, groupArray(ts) AS tss, groupArray(v) AS vs
        FROM (SELECT len, pattern, run, ts, v FROM ts_chunks ORDER BY len, pattern, run, ord)
        GROUP BY len, pattern, run
        ORDER BY len, pattern, run DESC
        SETTINGS max_threads = 1
    )
    GROUP BY len, pattern
    SETTINGS max_threads = 1
) AS a
INNER JOIN ts_chunks_expected AS e USING (len, pattern);

-- `addMany` with one array holding all the runs of a case.
SELECT 'addMany, one array per case (96 96):';
SELECT countIf(a.r = e.r), count()
FROM
(
    SELECT
        len, pattern,
        (timeSeriesRateToGrid(4000, 4000, 1, 4000)(tss, vs),
         timeSeriesChangesToGrid(4000, 4000, 1, 4000)(tss, vs),
         timeSeriesLastToGrid(4000, 4000, 1, 4000)(tss, vs),
         timeSeriesResetsToGrid(4000, 4000, 1, 4000)(tss, vs)) AS r
    FROM
    (
        SELECT len, pattern, groupArray(ts) AS tss, groupArray(v) AS vs
        FROM (SELECT len, pattern, ts, v FROM ts_chunks ORDER BY len, pattern, run, ord)
        GROUP BY len, pattern
        SETTINGS max_threads = 1
    )
    GROUP BY len, pattern
) AS a
INNER JOIN ts_chunks_expected AS e USING (len, pattern);

-- `-State` / `-Merge` of one partial state per run, merged from the first run to the last one and in the opposite order.
-- The sorted chunks of the merged states are only put in order if they don't overlap, and are merged otherwise.
SELECT 'merge of partial states, ascending (96 96):';
SELECT countIf(a.r = e.r), count()
FROM
(
    SELECT
        len, pattern,
        (timeSeriesRateToGridMerge(4000, 4000, 1, 4000)(s1),
         timeSeriesChangesToGridMerge(4000, 4000, 1, 4000)(s2),
         timeSeriesLastToGridMerge(4000, 4000, 1, 4000)(s3),
         timeSeriesResetsToGridMerge(4000, 4000, 1, 4000)(s4)) AS r
    FROM
    (
        SELECT
            len, pattern, run,
            timeSeriesRateToGridState(4000, 4000, 1, 4000)(ts, v) AS s1,
            timeSeriesChangesToGridState(4000, 4000, 1, 4000)(ts, v) AS s2,
            timeSeriesLastToGridState(4000, 4000, 1, 4000)(ts, v) AS s3,
            timeSeriesResetsToGridState(4000, 4000, 1, 4000)(ts, v) AS s4
        FROM ts_chunks
        GROUP BY len, pattern, run
        ORDER BY len, pattern, run
        SETTINGS max_threads = 1
    )
    GROUP BY len, pattern
    SETTINGS max_threads = 1
) AS a
INNER JOIN ts_chunks_expected AS e USING (len, pattern);

SELECT 'merge of partial states, descending (96 96):';
SELECT countIf(a.r = e.r), count()
FROM
(
    SELECT
        len, pattern,
        (timeSeriesRateToGridMerge(4000, 4000, 1, 4000)(s1),
         timeSeriesChangesToGridMerge(4000, 4000, 1, 4000)(s2),
         timeSeriesLastToGridMerge(4000, 4000, 1, 4000)(s3),
         timeSeriesResetsToGridMerge(4000, 4000, 1, 4000)(s4)) AS r
    FROM
    (
        SELECT
            len, pattern, run,
            timeSeriesRateToGridState(4000, 4000, 1, 4000)(ts, v) AS s1,
            timeSeriesChangesToGridState(4000, 4000, 1, 4000)(ts, v) AS s2,
            timeSeriesLastToGridState(4000, 4000, 1, 4000)(ts, v) AS s3,
            timeSeriesResetsToGridState(4000, 4000, 1, 4000)(ts, v) AS s4
        FROM ts_chunks
        GROUP BY len, pattern, run
        ORDER BY len, pattern, run DESC
        SETTINGS max_threads = 1
    )
    GROUP BY len, pattern
    SETTINGS max_threads = 1
) AS a
INNER JOIN ts_chunks_expected AS e USING (len, pattern);

-- Serialization roundtrip. The states are stored while still unsorted in memory, so `serialize` writes a sorted copy.
-- `kind` 0 stores one state per case, `kind` 1 stores one state per run, so reading merges deserialized states
-- with the sample counts below and above the size of a chunk.
CREATE TABLE ts_chunks_states
(
    kind UInt8,
    len UInt16,
    pattern UInt8,
    run UInt8,
    st AggregateFunction(timeSeriesRateToGrid(4000, 4000, 1, 4000), DateTime64(3, 'UTC'), Float64),
    sl AggregateFunction(timeSeriesLastToGrid(4000, 4000, 1, 4000), DateTime64(3, 'UTC'), Float64)
)
ENGINE = AggregatingMergeTree ORDER BY (kind, len, pattern, run);

INSERT INTO ts_chunks_states
SELECT 0, len, pattern, 0, timeSeriesRateToGridState(4000, 4000, 1, 4000)(ts, v), timeSeriesLastToGridState(4000, 4000, 1, 4000)(ts, v)
FROM ts_chunks GROUP BY len, pattern SETTINGS max_threads = 1;

INSERT INTO ts_chunks_states
SELECT 1, len, pattern, run, timeSeriesRateToGridState(4000, 4000, 1, 4000)(ts, v), timeSeriesLastToGridState(4000, 4000, 1, 4000)(ts, v)
FROM ts_chunks GROUP BY len, pattern, run SETTINGS max_threads = 1;

SELECT 'serialization roundtrip (192 192):';
SELECT countIf(a.r = (e.r.1, e.r.3)), count()
FROM
(
    SELECT
        kind, len, pattern,
        (timeSeriesRateToGridMerge(4000, 4000, 1, 4000)(st), timeSeriesLastToGridMerge(4000, 4000, 1, 4000)(sl)) AS r
    FROM ts_chunks_states
    GROUP BY kind, len, pattern
) AS a
INNER JOIN ts_chunks_expected AS e USING (len, pattern);

-- Serialized-state merge over two loopback shards: every sample arrives twice, so all the chunks overlap and are merged.
SELECT 'remote() (96 96):';
SELECT countIf(a.r = e.r), count()
FROM
(
    SELECT
        len, pattern,
        (timeSeriesRateToGrid(4000, 4000, 1, 4000)(ts, v),
         timeSeriesChangesToGrid(4000, 4000, 1, 4000)(ts, v),
         timeSeriesLastToGrid(4000, 4000, 1, 4000)(ts, v),
         timeSeriesResetsToGrid(4000, 4000, 1, 4000)(ts, v)) AS r
    FROM remote('127.0.0.{1,2}', currentDatabase(), ts_chunks)
    GROUP BY len, pattern
) AS a
INNER JOIN ts_chunks_expected AS e USING (len, pattern);

DROP TABLE ts_chunks_states;
DROP VIEW ts_chunks_expected;
DROP TABLE ts_chunks_sorted;
DROP TABLE ts_chunks;
