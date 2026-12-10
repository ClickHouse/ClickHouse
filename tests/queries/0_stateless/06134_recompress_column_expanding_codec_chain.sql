-- The raw-block path of `ALTER TABLE ... RECOMPRESS COLUMN` writes compressed blocks by itself, without `CompressedWriteBuffer`,
-- so it has to limit the size of a block by the worst case of the new codec as well. A chain of expanding codecs
-- (60 stages of `FPC` below) may compress a block to about 1170 times its size, so a block of 1 MiB may take more than
-- the 512 MiB that a reader accepts. Such a block was written as it is, and with incompressible data the column
-- of the part could not be read anymore (`TOO_LARGE_SIZE_COMPRESSED`). The data here compresses well, which keeps
-- the test cheap: it checks that the block is split into blocks that the codec cannot compress to more than the limit.

SET allow_recompress_column = 1;
SET mutations_sync = 2;
SET check_query_single_value_result = 1;

DROP TABLE IF EXISTS t_recompress_expanding_chain;

-- With these settings the column `x` is a single compressed block of 1 MiB, whatever the test run randomizes.
CREATE TABLE t_recompress_expanding_chain (id UInt64, x Float32 CODEC(NONE))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    index_granularity = 8192, index_granularity_bytes = 0,
    min_compress_block_size = 1048576, max_compress_block_size = 1048576,
    min_columns_to_activate_adaptive_write_buffer = 500,
    ratio_of_defaults_for_sparse_serialization = 1.0;

INSERT INTO t_recompress_expanding_chain SELECT number, intDiv(number, 8192) FROM numbers(262144) SETTINGS max_insert_threads = 1;
OPTIMIZE TABLE t_recompress_expanding_chain FINAL;

-- The number of bytes of `x` in the largest compressed block, according to the marks.
SELECT 'largest block before', max(bytes) FROM
(
    SELECT part_name, `x.mark`.offset_in_compressed_file AS block, sum(rows_in_granule) * 4 AS bytes
    FROM mergeTreeIndex(currentDatabase(), t_recompress_expanding_chain, with_marks = true)
    GROUP BY part_name, block
);
SELECT 'data before', count(), sum(x), sum(cityHash64(id, x)) FROM t_recompress_expanding_chain;

ALTER TABLE t_recompress_expanding_chain MODIFY COLUMN x Float32 CODEC(
    FPC, FPC, FPC, FPC, FPC, FPC, FPC, FPC, FPC, FPC,
    FPC, FPC, FPC, FPC, FPC, FPC, FPC, FPC, FPC, FPC,
    FPC, FPC, FPC, FPC, FPC, FPC, FPC, FPC, FPC, FPC,
    FPC, FPC, FPC, FPC, FPC, FPC, FPC, FPC, FPC, FPC,
    FPC, FPC, FPC, FPC, FPC, FPC, FPC, FPC, FPC, FPC,
    FPC, FPC, FPC, FPC, FPC, FPC, FPC, FPC, FPC, FPC);
ALTER TABLE t_recompress_expanding_chain RECOMPRESS COLUMN x;

SELECT 'the block is split', max(bytes) < 1048576 FROM
(
    SELECT part_name, `x.mark`.offset_in_compressed_file AS block, sum(rows_in_granule) * 4 AS bytes
    FROM mergeTreeIndex(currentDatabase(), t_recompress_expanding_chain, with_marks = true)
    GROUP BY part_name, block
);
SELECT 'data after', count(), sum(x), sum(cityHash64(id, x)) FROM t_recompress_expanding_chain;

-- The marks point into the new blocks: a range and single rows around the places where the block may be split.
SELECT 'range', count(), sum(x) FROM t_recompress_expanding_chain WHERE id BETWEEN 70000 AND 190000;
SELECT 'rows', groupArray(x) FROM
(
    SELECT x FROM t_recompress_expanding_chain
    WHERE id IN (0, 32767, 32768, 65535, 65536, 131071, 131072, 196607, 196608, 262143)
    ORDER BY id
);

CHECK TABLE t_recompress_expanding_chain;

DROP TABLE t_recompress_expanding_chain;
