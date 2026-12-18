-- `optimize_aggregation_max_by_sorting_key` with a function that is not deterministic in scope of the query
-- (`blockSize`) in the value of `argMax` or above `LIMIT BY`: skipping granules changes the blocks, so the value would
-- change for the kept rows. The optimization is not applied. A function that is constant in scope of the query (`now`)
-- does not matter.
-- `granules` prints the `MaxBySortingKey` step of `EXPLAIN indexes = 1`, or 'not applied'.

-- Disable force_primary_key_reverse_order: Test output depends on the physical sort order or on index analysis of an ascending key
SET force_primary_key_reverse_order = 0;
SET enable_parallel_replicas = 0;
-- One stream reading the part in order, so that the blocks are deterministic.
SET max_threads = 1, optimize_read_in_order = 0;
-- One part per `INSERT`, so that the number of granules is deterministic.
SET max_block_size = 65409, max_insert_block_size = 1048449, min_insert_block_size_rows = 1048449, min_insert_block_size_bytes = 0;

DROP TABLE IF EXISTS t;
CREATE TABLE t (k UInt8, m UInt32) ENGINE = MergeTree ORDER BY (k, m)
    SETTINGS index_granularity = 4, index_granularity_bytes = '10Mi';
-- 1 run of 12 rows: 3 granules.
INSERT INTO t SELECT 1, number FROM numbers(12);

SELECT '-- blockSize in argMax';
SELECT if(has(lines, 'MaxBySortingKey'), lines[indexOf(lines, 'MaxBySortingKey') + 3], 'not applied') AS granules
FROM (SELECT groupArray(trimLeft(explain)) AS lines FROM (EXPLAIN indexes = 1 SELECT k, argMax(blockSize(), m) FROM t GROUP BY k SETTINGS optimize_aggregation_max_by_sorting_key = 1));
SELECT k, argMax(blockSize(), m) FROM t GROUP BY k SETTINGS optimize_aggregation_max_by_sorting_key = 0;
SELECT k, argMax(blockSize(), m) FROM t GROUP BY k SETTINGS optimize_aggregation_max_by_sorting_key = 1;

SELECT '-- blockSize above LIMIT BY';
SELECT if(has(lines, 'MaxBySortingKey'), lines[indexOf(lines, 'MaxBySortingKey') + 3], 'not applied') AS granules
FROM (SELECT groupArray(trimLeft(explain)) AS lines FROM (EXPLAIN indexes = 1 SELECT k, m, blockSize() FROM t ORDER BY k, m DESC LIMIT 1 BY k SETTINGS optimize_aggregation_max_by_sorting_key = 1));
SELECT k, m, blockSize() FROM t ORDER BY k, m DESC LIMIT 1 BY k SETTINGS optimize_aggregation_max_by_sorting_key = 0;
SELECT k, m, blockSize() FROM t ORDER BY k, m DESC LIMIT 1 BY k SETTINGS optimize_aggregation_max_by_sorting_key = 1;

SELECT '-- now in argMax: the optimization still applies';
SELECT if(has(lines, 'MaxBySortingKey'), lines[indexOf(lines, 'MaxBySortingKey') + 3], 'not applied') AS granules
FROM (SELECT groupArray(trimLeft(explain)) AS lines FROM (EXPLAIN indexes = 1 SELECT k, argMax((m, now()), m).1 FROM t GROUP BY k SETTINGS optimize_aggregation_max_by_sorting_key = 1));
SELECT k, argMax((m, now()), m).1 FROM t GROUP BY k SETTINGS optimize_aggregation_max_by_sorting_key = 1;

DROP TABLE t;
