-- With `write_marks_blocks_offsets` a part has the sizes of the compressed blocks of its marks files (`marks_blocks.dat`),
-- and a compressed marks file of the part is loaded on demand: a read reads from the file only the blocks with the
-- marks it needs. Without them a compressed marks file is read as a whole.
--
-- A marks file that is not larger than what a seek costs (`remote_read_min_bytes_for_seek`, 4 MiB by default) is read
-- as a whole, and a read of marks is 256 KiB at least, unless a seek costs less. With a seek that costs nothing
-- a read is the blocks of the marks that are needed, and the small parts of this test show what is loaded.
-- The parts are small because merging and mutating granules is what a test pays for.

DROP TABLE IF EXISTS t_marks_wide;
DROP TABLE IF EXISTS t_marks_compact;
DROP TABLE IF EXISTS t_marks_without_blocks;
DROP TABLE IF EXISTS t_marks_last_block;

-- Blocks of 2048 bytes are 85 marks of 24 bytes: a marks file of this test is four blocks or six. A marks file of
-- more than one block gets the sizes of its blocks, and it is loaded on demand if it takes no more than four bytes
-- per mark, which is what is kept in memory compressed. Without the sparse serialization a column is one file,
-- with one file of marks. The blocks of the data are 64 bytes, so the marks of every eight rows point to a block of
-- their own, as the marks of the granules of a large part do: a reader that looks for the next mark with another
-- position finds it nearby.
CREATE TABLE t_marks_wide (key UInt64, value UInt64) ENGINE = MergeTree ORDER BY key
SETTINGS index_granularity = 1, index_granularity_bytes = '10M', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    compress_marks = 1, marks_compress_block_size = 2048, write_marks_blocks_offsets = 1,
    enable_vertical_merge_algorithm = 1, vertical_merge_algorithm_min_rows_to_activate = 1, vertical_merge_algorithm_min_columns_to_activate = 1,
    min_compress_block_size = 64, max_compress_block_size = 64, prewarm_mark_cache = 0, ratio_of_defaults_for_sparse_serialization = 1;

-- A compact part may be written in stripes of many granules, column by column (`compact_parts_max_granules_to_buffer`),
-- and then a reader looks at the marks of a whole stripe to find where the data of a column ends in it, which is most
-- of the marks of a part as small as this one. With a stripe of one granule the marks that a read looks at are next
-- to its rows.
CREATE TABLE t_marks_compact (key UInt64, value UInt64) ENGINE = MergeTree ORDER BY key
SETTINGS index_granularity = 1, index_granularity_bytes = '10M', min_bytes_for_wide_part = '10G', min_rows_for_wide_part = 0,
    compress_marks = 1, marks_compress_block_size = 2048, write_marks_blocks_offsets = 1, compact_parts_max_granules_to_buffer = 1,
    min_compress_block_size = 64, max_compress_block_size = 64, prewarm_mark_cache = 0, ratio_of_defaults_for_sparse_serialization = 1;

CREATE TABLE t_marks_without_blocks (key UInt64, value UInt64) ENGINE = MergeTree ORDER BY key
SETTINGS index_granularity = 1, index_granularity_bytes = '10M', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    compress_marks = 1, marks_compress_block_size = 2048, write_marks_blocks_offsets = 0,
    min_compress_block_size = 64, max_compress_block_size = 64, prewarm_mark_cache = 0, ratio_of_defaults_for_sparse_serialization = 1;

-- 2731 marks of 24 bytes in blocks of 64 KiB, the default: the second block has nothing but the last eight bytes
-- of the file, which are the granularity of the last row.
CREATE TABLE t_marks_last_block (key UInt64) ENGINE = MergeTree ORDER BY key
SETTINGS index_granularity = 1, index_granularity_bytes = '10M', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    compress_marks = 1, marks_compress_block_size = 65536, write_marks_blocks_offsets = 1,
    min_compress_block_size = 64, max_compress_block_size = 64, prewarm_mark_cache = 0, ratio_of_defaults_for_sparse_serialization = 1;

-- The replicas of a query with parallel replicas load the marks, and the events of this query do not have them.
SET enable_parallel_replicas = 0;
SET max_insert_threads = 1, max_block_size = 65536, min_insert_block_size_rows = 65536, min_insert_block_size_bytes = 0;

INSERT INTO t_marks_wide SELECT number, number * 3 FROM numbers(150);
INSERT INTO t_marks_wide SELECT number, number * 3 FROM numbers(150, 150);
INSERT INTO t_marks_compact SELECT number, number * 3 FROM numbers(150);
INSERT INTO t_marks_compact SELECT number, number * 3 FROM numbers(150, 150);
INSERT INTO t_marks_without_blocks SELECT number, number * 3 FROM numbers(300);
INSERT INTO t_marks_last_block SELECT number FROM numbers(2730);

-- A vertical merge: the column that is not in the key is written by a writer of its own.
OPTIMIZE TABLE t_marks_wide FINAL;
OPTIMIZE TABLE t_marks_compact FINAL;

SELECT table, part_type, marks FROM system.parts
WHERE database = currentDatabase() AND table LIKE 't_marks_%' AND active ORDER BY table;

SELECT 'merged parts';
SELECT sum(cityHash64(key, value)) FROM t_marks_wide WHERE key BETWEEN 150 AND 159
SETTINGS remote_read_min_bytes_for_seek = 0, log_comment = '06502_wide_merged';
-- How many marks a read of a compact part looks at also depends on its reader, so the read whose marks are counted
-- takes the one that reads all the columns from one buffer, wherever the multibuffer reader exists.
SELECT sum(cityHash64(key, value)) FROM t_marks_compact WHERE key BETWEEN 150 AND 159
SETTINGS remote_read_min_bytes_for_seek = 0, merge_tree_compact_parts_min_granules_to_multibuffer_read = 1000000, log_comment = '06502_compact_merged';
SELECT sum(cityHash64(key, value)) FROM t_marks_without_blocks WHERE key BETWEEN 150 AND 159
SETTINGS remote_read_min_bytes_for_seek = 0, log_comment = '06502_without_blocks';
SELECT sum(cityHash64(number, number * 3)) FROM numbers(150, 10);

-- The part is loaded from the disk again, and nothing of its marks is in the cache.
SELECT 'an attached part';
ALTER TABLE t_marks_wide DETACH PARTITION tuple();
ALTER TABLE t_marks_wide ATTACH PARTITION tuple();
SELECT sum(cityHash64(key, value)) FROM t_marks_wide WHERE key BETWEEN 250 AND 259 SETTINGS log_comment = '06502_wide_default_read';
SELECT sum(cityHash64(number, number * 3)) FROM numbers(250, 10);
ALTER TABLE t_marks_wide DETACH PARTITION tuple();
ALTER TABLE t_marks_wide ATTACH PARTITION tuple();
SELECT sum(cityHash64(key, value)) FROM t_marks_wide WHERE key BETWEEN 250 AND 259
SETTINGS remote_read_min_bytes_for_seek = 0, log_comment = '06502_wide_attached';

-- A mutation that writes one column links the files of the other columns and the file with the sizes of the blocks
-- into the new part. The marks file of the column that is not written is the same file, so it is loaded on demand.
SELECT 'a mutated part';
ALTER TABLE t_marks_wide UPDATE value = value + 1 WHERE 1 SETTINGS mutations_sync = 2;
SELECT sum(cityHash64(key)) FROM t_marks_wide WHERE key BETWEEN 100 AND 109
SETTINGS remote_read_min_bytes_for_seek = 0, log_comment = '06502_wide_mutated';
SELECT sum(cityHash64(number)) FROM numbers(100, 10);
SELECT sum(cityHash64(key, value)) FROM t_marks_wide WHERE key BETWEEN 100 AND 109 SETTINGS remote_read_min_bytes_for_seek = 0;
SELECT sum(cityHash64(number, number * 3 + 1)) FROM numbers(100, 10);

SELECT 'the whole tables';
SELECT sum(cityHash64(key, value)) FROM t_marks_wide SETTINGS remote_read_min_bytes_for_seek = 0;
SELECT sum(cityHash64(number, number * 3 + 1)) FROM numbers(300);
SELECT sum(cityHash64(key, value)) FROM t_marks_compact SETTINGS remote_read_min_bytes_for_seek = 0;
SELECT sum(cityHash64(number, number * 3)) FROM numbers(300);

-- A read that wants all the marks of a file after a read of a few of them: the last block of the file is loaded
-- although no mark is in it.
SELECT 'the last block';
SELECT sum(cityHash64(key)) FROM t_marks_last_block WHERE key BETWEEN 100 AND 109 SETTINGS remote_read_min_bytes_for_seek = 0;
SELECT sum(cityHash64(number)) FROM numbers(100, 10);
SELECT count() FROM mergeTreeIndex(currentDatabase(), t_marks_last_block, with_marks = true)
WHERE `key.mark`.1 IS NOT NULL SETTINGS remote_read_min_bytes_for_seek = 0;
SELECT sum(cityHash64(key)) FROM t_marks_last_block SETTINGS remote_read_min_bytes_for_seek = 0;
SELECT sum(cityHash64(number)) FROM numbers(2730);

CHECK TABLE t_marks_wide SETTINGS check_query_single_value_result = 1;
CHECK TABLE t_marks_compact SETTINGS check_query_single_value_result = 1;

SYSTEM FLUSH LOGS query_log;

-- The marks of a column are 301. A read of ten rows loads the marks of a block or two of the four blocks of a file,
-- if the part has the sizes of the blocks, and if the file is larger than what a seek costs.
SELECT log_comment, ProfileEvents['LoadedMarksCount'] > 0 AS loaded,
    ProfileEvents['LoadedMarksCount'] < if(log_comment = '06502_wide_mutated', 200, 400) AS a_part_of_the_marks
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 10 MINUTE AND current_database = currentDatabase()
    AND log_comment IN ('06502_wide_merged', '06502_compact_merged', '06502_without_blocks', '06502_wide_default_read', '06502_wide_attached', '06502_wide_mutated')
    AND type = 'QueryFinish'
ORDER BY log_comment;

DROP TABLE t_marks_wide;
DROP TABLE t_marks_compact;
DROP TABLE t_marks_without_blocks;
DROP TABLE t_marks_last_block;
