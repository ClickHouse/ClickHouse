-- A read that needs only the beginning of a ZSTD-compressed block decompresses only the ZSTD blocks of its frame up to
-- the needed data; later reads of the same block continue the frame.
-- Blocks smaller than a granule of `t` (8192 rows) make the prefix read decompress more than half of the full read.
-- Random settings limits: max_block_size=(8192, None)
-- Disable force_primary_key_reverse_order: Test output depends on the physical sort order or on index analysis of an ascending key
SET force_primary_key_reverse_order = 0;

SET max_threads = 1, use_uncompressed_cache = 0, use_query_condition_cache = 0, use_columns_cache = 0,
    enable_parallel_replicas = 0, merge_tree_min_rows_for_seek = 0, merge_tree_min_bytes_for_seek = 0;
-- The test checks the decompression of the bulk reader of `String`, and a deduplicated column is read in another way.
SET deduplicate_strings_on_read = 0;

DROP TABLE IF EXISTS t;
DROP TABLE IF EXISTS t2;
DROP TABLE IF EXISTS t3;

CREATE TABLE t (k UInt32, f UInt8, s String CODEC(ZSTD(1)))
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = 0,
    min_compress_block_size = 65536, max_compress_block_size = 1048576,
    serialization_info_version = 'with_types', string_serialization_version = 'with_size_stream',
    ratio_of_defaults_for_sparse_serialization = 1, min_columns_to_activate_adaptive_write_buffer = 0;

-- 16 granules with about 850 KB of `s` each: one compressed block per granule, at least 7 ZSTD blocks. Every row of every
-- fourth granule passes `f = 1`, only the first 100 rows of the others.
INSERT INTO t SELECT number, intDiv(number, 8192) % 4 = 0 OR number % 8192 < 100, concat(toString(number), ':', repeat(hex(cityHash64(number)), 6))
FROM numbers(16 * 8192);
OPTIMIZE TABLE t FINAL;

SELECT count(), sum(cityHash64(s)) FROM t PREWHERE f = 1 SETTINGS log_comment = 'prefix';
SELECT count(), sum(cityHash64(s)) FROM t WHERE f = 1 SETTINGS optimize_move_to_prewhere = 0, query_plan_optimize_prewhere = 0;
SELECT count(), sum(cityHash64(s)) FROM t SETTINGS log_comment = 'full';

-- The prefix read decompresses less than half of what the full read does.
SYSTEM FLUSH LOGS query_log;
SELECT 2 * sumIf(ProfileEvents['CompressedReadBufferBytes'], log_comment = 'prefix')
    < sumIf(ProfileEvents['CompressedReadBufferBytes'], log_comment = 'full')
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('prefix', 'full');

-- Blocks read to the end in steps.
SELECT count(), sum(cityHash64(s)) FROM t SETTINGS max_block_size = 1000;
-- Granules read to the end in steps, then granules read only in their first rows, in the same stream.
SELECT count(), sum(cityHash64(s)) FROM t PREWHERE f = 1 SETTINGS max_block_size = 1000, log_comment = 'steps_prefix';

-- The first rows of the granules are still decompressed partially after frames read to the end.
SYSTEM FLUSH LOGS query_log;
SELECT sumIf(ProfileEvents['CompressedReadBufferBytes'], log_comment = 'steps_prefix')
    < sumIf(ProfileEvents['CompressedReadBufferBytes'], log_comment = 'full')
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('steps_prefix', 'full');

-- About 10 granules per compressed block: the reader seeks inside a partially decompressed block. Uncompressed marks and
-- primary index, so that loading them is not counted in the profile events below. `t3` is the same with LZ4, whose blocks
-- are always decompressed at once.
CREATE TABLE t2 (k UInt32, f UInt8, s String CODEC(ZSTD(1)))
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 1024, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = 0,
    min_compress_block_size = 1048576, max_compress_block_size = 1048576,
    serialization_info_version = 'with_types', string_serialization_version = 'with_size_stream',
    ratio_of_defaults_for_sparse_serialization = 1, compress_marks = 0, compress_primary_key = 0,
    min_columns_to_activate_adaptive_write_buffer = 0;
INSERT INTO t2 SELECT * FROM t;
OPTIMIZE TABLE t2 FINAL;

CREATE TABLE t3 (k UInt32, f UInt8, s String CODEC(LZ4))
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 1024, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = 0,
    min_compress_block_size = 1048576, max_compress_block_size = 1048576,
    serialization_info_version = 'with_types', string_serialization_version = 'with_size_stream',
    ratio_of_defaults_for_sparse_serialization = 1, compress_marks = 0, compress_primary_key = 0,
    min_columns_to_activate_adaptive_write_buffer = 0;
INSERT INTO t3 SELECT * FROM t;
OPTIMIZE TABLE t3 FINAL;

SELECT k, cityHash64(s) FROM t2 WHERE k IN (5, 3500, 7300, 9000) ORDER BY k;

SELECT count(), sum(cityHash64(s)) FROM t2 WHERE k = 5 SETTINGS log_comment = 'one_granule';
SELECT count(), sum(cityHash64(s)) FROM t2 WHERE k IN (5, 3500) SETTINGS log_comment = 'seek';
SELECT count(), sum(cityHash64(s)) FROM t3 WHERE k IN (5, 3500) SETTINGS log_comment = 'seek_lz4';
SELECT count(), sum(cityHash64(s)) FROM t2 WHERE k < 3072 SETTINGS max_block_size = 1000, log_comment = 'steps';
SELECT count(), sum(cityHash64(s)) FROM t2 WHERE k < 3072 SETTINGS max_block_size = 65536, log_comment = 'one_step';
SELECT count(), sum(cityHash64(s)) FROM t3 WHERE k < 3072 SETTINGS max_block_size = 1000, log_comment = 'steps_lz4';

-- The seek to the fourth granule and the reads in steps continue the frame: no block is read again, and less than the
-- whole block is decompressed. The seek decompresses more than the first granule, the steps as much as one read.
SYSTEM FLUSH LOGS query_log;
WITH
    sumIf(ProfileEvents['CompressedReadBufferBytes'], log_comment = 'one_granule') AS one_granule,
    sumIf(ProfileEvents['CompressedReadBufferBytes'], log_comment = 'seek') AS seek,
    sumIf(ProfileEvents['CompressedReadBufferBytes'], log_comment = 'seek_lz4') AS seek_lz4,
    sumIf(ProfileEvents['CompressedReadBufferBytes'], log_comment = 'steps') AS steps,
    sumIf(ProfileEvents['CompressedReadBufferBytes'], log_comment = 'one_step') AS one_step,
    sumIf(ProfileEvents['CompressedReadBufferBytes'], log_comment = 'steps_lz4') AS steps_lz4,
    sumIf(ProfileEvents['CompressedReadBufferBlocks'], log_comment = 'one_granule') AS blocks_one_granule,
    sumIf(ProfileEvents['CompressedReadBufferBlocks'], log_comment = 'seek') AS blocks_seek,
    sumIf(ProfileEvents['CompressedReadBufferBlocks'], log_comment = 'steps') AS blocks_steps
SELECT blocks_seek = blocks_one_granule AND one_granule < seek AND seek < seek_lz4,
    blocks_steps = blocks_one_granule AND steps = one_step AND steps < steps_lz4
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish'
    AND log_comment IN ('one_granule', 'seek', 'seek_lz4', 'steps', 'one_step', 'steps_lz4');

DROP TABLE t;
DROP TABLE t2;
DROP TABLE t3;
