-- The marks of a file that is not compressed are loaded on demand: a read reads from the file only the blocks with the
-- marks it needs, because a mark is at a known place of such a file. The tables are small: writing granules is what
-- a test pays for.

DROP TABLE IF EXISTS t_marks_wide;
DROP TABLE IF EXISTS t_marks_wide_fixed_granularity;
DROP TABLE IF EXISTS t_marks_compact;

-- 12289 marks of 24 bytes: a file of 295 KB, four and a half blocks of 64 KiB. Without the sparse serialization
-- a column is one file, with one file of marks.
CREATE TABLE t_marks_wide (key UInt64) ENGINE = MergeTree ORDER BY key
SETTINGS index_granularity = 1, index_granularity_bytes = '10M', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    compress_marks = 0, prewarm_mark_cache = 0, ratio_of_defaults_for_sparse_serialization = 1;

-- The marks without the granularity, 16 bytes: a file of two blocks.
CREATE TABLE t_marks_wide_fixed_granularity (key UInt64) ENGINE = MergeTree ORDER BY key
SETTINGS index_granularity = 1, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    compress_marks = 0, prewarm_mark_cache = 0, ratio_of_defaults_for_sparse_serialization = 1;

-- Rows of 40 bytes, the marks of the two columns and the granularity: a file of two blocks.
CREATE TABLE t_marks_compact (key UInt64, value UInt64) ENGINE = MergeTree ORDER BY key
SETTINGS index_granularity = 1, index_granularity_bytes = '10M', min_bytes_for_wide_part = '10G', min_rows_for_wide_part = 0,
    compress_marks = 0, prewarm_mark_cache = 0, ratio_of_defaults_for_sparse_serialization = 1;

-- One part for a table.
SET max_insert_threads = 1, max_block_size = 65536, min_insert_block_size_rows = 65536, min_insert_block_size_bytes = 0;

INSERT INTO t_marks_wide SELECT number FROM numbers(12288);
INSERT INTO t_marks_wide_fixed_granularity SELECT number FROM numbers(4608);
INSERT INTO t_marks_compact SELECT number, number * 3 FROM numbers(3072);

SELECT table, part_type, marks FROM system.parts
WHERE database = currentDatabase() AND table LIKE 't_marks_%' AND active ORDER BY table;

-- The replicas of a query with parallel replicas load the marks, and the events of this query do not have them.
SET enable_parallel_replicas = 0;

SELECT 'a range';
SELECT sum(cityHash64(key)) FROM t_marks_wide WHERE key BETWEEN 6000 AND 6009 SETTINGS log_comment = '06502_range_in_the_middle';
SELECT sum(cityHash64(number)) FROM numbers(6000, 10);
SELECT sum(cityHash64(key)) FROM t_marks_wide_fixed_granularity WHERE key BETWEEN 4000 AND 4009;
SELECT sum(cityHash64(number)) FROM numbers(4000, 10);
SELECT sum(cityHash64(key, value)) FROM t_marks_compact WHERE key BETWEEN 3000 AND 3009;
SELECT sum(cityHash64(number, number * 3)) FROM numbers(3000, 10);

SELECT 'another range';
SELECT sum(cityHash64(key)) FROM t_marks_wide WHERE key BETWEEN 100 AND 109;
SELECT sum(cityHash64(number)) FROM numbers(100, 10);

SELECT 'the whole table';
SELECT sum(cityHash64(key)) FROM t_marks_wide;
SELECT sum(cityHash64(number)) FROM numbers(12288);
SELECT sum(cityHash64(key)) FROM t_marks_wide_fixed_granularity;
SELECT sum(cityHash64(number)) FROM numbers(4608);
SELECT sum(cityHash64(key, value)) FROM t_marks_compact;
SELECT sum(cityHash64(number, number * 3)) FROM numbers(3072);

-- The marks that were loaded on demand, and then as a whole. The rows are at different places of the data file.
SELECT 'all marks';
SELECT count(), uniqExact(`key.mark`) FROM mergeTreeIndex(currentDatabase(), t_marks_wide, with_marks = true) WHERE rows_in_granule > 0;

SELECT 'a range after all marks';
SELECT sum(cityHash64(key)) FROM t_marks_wide WHERE key BETWEEN 9000 AND 9009;
SELECT sum(cityHash64(number)) FROM numbers(9000, 10);

CHECK TABLE t_marks_wide SETTINGS check_query_single_value_result = 1;
CHECK TABLE t_marks_compact SETTINGS check_query_single_value_result = 1;

SYSTEM FLUSH LOGS query_log;

-- The read of a range in the middle of the table loads the marks from the block of the range to the end of the file,
-- which is less than a read of 256 KiB, and not the marks before it.
SELECT log_comment, ProfileEvents['LoadedMarksCount'] > 0 AS loaded, ProfileEvents['LoadedMarksCount'] < 12289 AS not_all_marks
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 10 MINUTE AND current_database = currentDatabase()
    AND log_comment = '06502_range_in_the_middle' AND type = 'QueryFinish';

DROP TABLE t_marks_wide;
DROP TABLE t_marks_wide_fixed_granularity;
DROP TABLE t_marks_compact;
