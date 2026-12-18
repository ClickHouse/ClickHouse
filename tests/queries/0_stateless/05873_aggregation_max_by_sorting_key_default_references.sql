-- `optimize_aggregation_max_by_sorting_key` with a column added after the insert, whose default expression references
-- another column with an expression (`ALIAS`, `EPHEMERAL`): the reader expands it when it
-- computes the default for the parts that do not have the column, so a stateful function there would change the values
-- of the kept rows. The optimization is not applied when such an expression calls a function.
-- `granules` prints the `MaxBySortingKey` step of `EXPLAIN indexes = 1`, or 'not applied'.

-- Disable force_primary_key_reverse_order: Test output depends on the physical sort order or on index analysis of an ascending key
SET force_primary_key_reverse_order = 0;
SET enable_parallel_replicas = 0;
-- One stream reading the part in order, so that the row numbers are deterministic.
SET max_threads = 1, optimize_read_in_order = 0;
-- One part per `INSERT`, so that the number of granules is deterministic.
SET max_block_size = 65409, max_insert_block_size = 1048449, min_insert_block_size_rows = 1048449, min_insert_block_size_bytes = 0;

DROP TABLE IF EXISTS t;

SELECT '-- DEFAULT of a stateful ALIAS';
CREATE TABLE t (k UInt8, m UInt32) ENGINE = MergeTree ORDER BY (k, m)
    SETTINGS index_granularity = 4, index_granularity_bytes = '10Mi';
-- 1 run of 12 rows: 3 granules.
INSERT INTO t SELECT 1, number FROM numbers(12);
ALTER TABLE t ADD COLUMN x UInt64 ALIAS rowNumberInAllBlocks();
ALTER TABLE t ADD COLUMN y UInt64 DEFAULT x;
SELECT if(has(lines, 'MaxBySortingKey'), lines[indexOf(lines, 'MaxBySortingKey') + 3], 'not applied') AS granules
FROM (SELECT groupArray(trimLeft(explain)) AS lines FROM (EXPLAIN indexes = 1 SELECT k, argMax(y, m) FROM t GROUP BY k SETTINGS optimize_aggregation_max_by_sorting_key = 1));
SELECT k, argMax(y, m) FROM t GROUP BY k SETTINGS optimize_aggregation_max_by_sorting_key = 0;
SELECT k, argMax(y, m) FROM t GROUP BY k SETTINGS optimize_aggregation_max_by_sorting_key = 1;
SELECT if(has(lines, 'MaxBySortingKey'), lines[indexOf(lines, 'MaxBySortingKey') + 3], 'not applied') AS granules
FROM (SELECT groupArray(trimLeft(explain)) AS lines FROM (EXPLAIN indexes = 1 SELECT k, m, y FROM t ORDER BY k, m DESC LIMIT 1 BY k SETTINGS optimize_aggregation_max_by_sorting_key = 1));
SELECT k, m, y FROM t ORDER BY k, m DESC LIMIT 1 BY k SETTINGS optimize_aggregation_max_by_sorting_key = 0;
SELECT k, m, y FROM t ORDER BY k, m DESC LIMIT 1 BY k SETTINGS optimize_aggregation_max_by_sorting_key = 1;
DROP TABLE t;

SELECT '-- DEFAULT of a stateful EPHEMERAL';
CREATE TABLE t (k UInt8, m UInt32) ENGINE = MergeTree ORDER BY (k, m)
    SETTINGS index_granularity = 4, index_granularity_bytes = '10Mi';
INSERT INTO t SELECT 1, number FROM numbers(12);
ALTER TABLE t ADD COLUMN x UInt64 EPHEMERAL rowNumberInAllBlocks();
ALTER TABLE t ADD COLUMN y UInt64 DEFAULT x;
SELECT if(has(lines, 'MaxBySortingKey'), lines[indexOf(lines, 'MaxBySortingKey') + 3], 'not applied') AS granules
FROM (SELECT groupArray(trimLeft(explain)) AS lines FROM (EXPLAIN indexes = 1 SELECT k, argMax(y, m) FROM t GROUP BY k SETTINGS optimize_aggregation_max_by_sorting_key = 1));
SELECT k, argMax(y, m) FROM t GROUP BY k SETTINGS optimize_aggregation_max_by_sorting_key = 0;
SELECT k, argMax(y, m) FROM t GROUP BY k SETTINGS optimize_aggregation_max_by_sorting_key = 1;
DROP TABLE t;

SELECT '-- DEFAULT of an ALIAS without functions: the optimization still applies';
CREATE TABLE t (k UInt8, m UInt32) ENGINE = MergeTree ORDER BY (k, m)
    SETTINGS index_granularity = 4, index_granularity_bytes = '10Mi';
INSERT INTO t SELECT 1, number FROM numbers(12);
ALTER TABLE t ADD COLUMN x UInt32 ALIAS m;
ALTER TABLE t ADD COLUMN y UInt64 DEFAULT x;
SELECT if(has(lines, 'MaxBySortingKey'), lines[indexOf(lines, 'MaxBySortingKey') + 3], 'not applied') AS granules
FROM (SELECT groupArray(trimLeft(explain)) AS lines FROM (EXPLAIN indexes = 1 SELECT k, argMax(y, m) FROM t GROUP BY k SETTINGS optimize_aggregation_max_by_sorting_key = 1));
SELECT k, argMax(y, m) FROM t GROUP BY k SETTINGS optimize_aggregation_max_by_sorting_key = 0;
SELECT k, argMax(y, m) FROM t GROUP BY k SETTINGS optimize_aggregation_max_by_sorting_key = 1;
DROP TABLE t;
