-- The marks of a file that is not compressed are loaded on demand: a read reads from the file only the blocks with the
-- marks it needs, because a mark is at a known place of such a file. The marks of a compressed file are read as a whole.

DROP TABLE IF EXISTS t_marks_wide;
DROP TABLE IF EXISTS t_marks_wide_compressed;
DROP TABLE IF EXISTS t_marks_wide_fixed_granularity;
DROP TABLE IF EXISTS t_marks_compact;

-- 100000 marks of 24 bytes for a column: a file of 2.4 MB.
CREATE TABLE t_marks_wide (key UInt64, value String) ENGINE = MergeTree ORDER BY key
SETTINGS index_granularity = 2, index_granularity_bytes = '10M', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    compress_marks = 0, prewarm_mark_cache = 0;

CREATE TABLE t_marks_wide_compressed (key UInt64, value String) ENGINE = MergeTree ORDER BY key
SETTINGS index_granularity = 2, index_granularity_bytes = '10M', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    compress_marks = 1, prewarm_mark_cache = 0;

-- The marks without the granularity: 16 bytes.
CREATE TABLE t_marks_wide_fixed_granularity (key UInt64, value String) ENGINE = MergeTree ORDER BY key
SETTINGS index_granularity = 2, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    compress_marks = 0, prewarm_mark_cache = 0;

-- 20000 rows of marks, 56 bytes each: the marks of the three columns and the granularity.
CREATE TABLE t_marks_compact (key UInt64, value String, number UInt32) ENGINE = MergeTree ORDER BY key
SETTINGS index_granularity = 2, index_granularity_bytes = '10M', min_bytes_for_wide_part = '10G', min_rows_for_wide_part = 0,
    compress_marks = 0, prewarm_mark_cache = 0;

-- One part for a table.
SET max_insert_threads = 1, max_block_size = 200000, min_insert_block_size_rows = 200000, min_insert_block_size_bytes = 0;

INSERT INTO t_marks_wide SELECT number, toString(number) FROM numbers(200000);
INSERT INTO t_marks_wide_compressed SELECT number, toString(number) FROM numbers(200000);
INSERT INTO t_marks_wide_fixed_granularity SELECT number, toString(number) FROM numbers(200000);
INSERT INTO t_marks_compact SELECT number, toString(number), number FROM numbers(40000);

SELECT table, part_type, marks FROM system.parts
WHERE database = currentDatabase() AND table LIKE 't_marks_%' AND active ORDER BY table;

-- The replicas of a query with parallel replicas load the marks, and the events of this query do not have them.
SET enable_parallel_replicas = 0;

SELECT 'a range';
SELECT sum(cityHash64(key, value)) FROM t_marks_wide WHERE key BETWEEN 100000 AND 100999 SETTINGS log_comment = '06502_wide_range';
SELECT sum(cityHash64(key, value)) FROM t_marks_wide_compressed WHERE key BETWEEN 100000 AND 100999 SETTINGS log_comment = '06502_wide_compressed_range';
SELECT sum(cityHash64(key, value)) FROM t_marks_wide_fixed_granularity WHERE key BETWEEN 100000 AND 100999 SETTINGS log_comment = '06502_wide_fixed_granularity_range';
SELECT sum(cityHash64(number, toString(number))) FROM numbers(100000, 1000);

SELECT sum(cityHash64(key, value, number)) FROM t_marks_compact WHERE key BETWEEN 20000 AND 20999 SETTINGS log_comment = '06502_compact_range';
SELECT sum(cityHash64(number, toString(number), toUInt32(number))) FROM numbers(20000, 1000);

SELECT 'ranges all over the table';
SELECT sum(cityHash64(key)) FROM t_marks_wide WHERE key IN (1000, 100000, 199000) SETTINGS log_comment = '06502_wide_ranges';
SELECT sum(cityHash64(number)) FROM numbers(200000) WHERE number IN (1000, 100000, 199000);

SELECT 'the whole table';
SELECT sum(cityHash64(key, value)) FROM t_marks_wide;
SELECT sum(cityHash64(key, value)) FROM t_marks_wide_fixed_granularity;
SELECT sum(cityHash64(number, toString(number))) FROM numbers(200000);
SELECT sum(cityHash64(key, value, number)) FROM t_marks_compact;
SELECT sum(cityHash64(number, toString(number), toUInt32(number))) FROM numbers(40000);

SELECT 'a range after the whole table';
SELECT sum(cityHash64(key, value)) FROM t_marks_wide WHERE key BETWEEN 150000 AND 150999;
SELECT sum(cityHash64(number, toString(number))) FROM numbers(150000, 1000);

-- The data files of the two tables are the same, so the marks are the same too: the ones that were loaded on demand
-- and then as a whole, and the ones that were loaded from a compressed file.
SELECT 'all marks';
SELECT
    (SELECT (count(), sum(cityHash64(mark_number, `key.mark`, `value.mark`))) FROM mergeTreeIndex(currentDatabase(), t_marks_wide, with_marks = true))
    = (SELECT (count(), sum(cityHash64(mark_number, `key.mark`, `value.mark`))) FROM mergeTreeIndex(currentDatabase(), t_marks_wide_compressed, with_marks = true));
SELECT count() > 90000 FROM mergeTreeIndex(currentDatabase(), t_marks_wide, with_marks = true) WHERE `key.mark`.1 IS NOT NULL;

SELECT 'a range after all marks';
SELECT sum(cityHash64(key, value)) FROM t_marks_wide WHERE key BETWEEN 50000 AND 50999;
SELECT sum(cityHash64(number, toString(number))) FROM numbers(50000, 1000);

CHECK TABLE t_marks_wide SETTINGS check_query_single_value_result = 1;
CHECK TABLE t_marks_compact SETTINGS check_query_single_value_result = 1;

SYSTEM FLUSH LOGS query_log;

-- A read of a range loads the marks of a few blocks of the files, not all the marks of a column.
-- A compressed file is read as a whole, and then its blocks are decoded on demand.
SELECT log_comment,
    ProfileEvents['LoadedMarksCount'] > 0 AS loaded,
    ProfileEvents['LoadedMarksCount'] < if(log_comment = '06502_compact_range', 60000, 100000) AS not_all_marks_of_a_file
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 10 MINUTE AND current_database = currentDatabase()
    AND log_comment IN ('06502_wide_range', '06502_wide_compressed_range', '06502_wide_fixed_granularity_range', '06502_compact_range', '06502_wide_ranges')
    AND type = 'QueryFinish'
ORDER BY log_comment;

DROP TABLE t_marks_wide;
DROP TABLE t_marks_wide_compressed;
DROP TABLE t_marks_wide_fixed_granularity;
DROP TABLE t_marks_compact;
