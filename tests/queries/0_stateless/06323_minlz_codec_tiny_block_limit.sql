-- The `MinLZ` codec asks every block of its SIMD format to be at least `MIN_SAVING` = 64 bytes smaller than
-- the data, so for the sizes 65 to 68 the limit of the block is below the five bytes of the block header that
-- the encoder has already written: the first chunk of such a block does not fit the limit, nothing more of it
-- is coded, the block is dropped and the codec stores the data in another way. At 64 bytes and below there is
-- no SIMD block at all, and from 69 bytes the first chunk fits again. In every case the column reads back
-- what was written, at the levels 4 to 7, which are the levels that write these blocks.
-- Expected behaviour: `SIMDBlock::compress` in src/Compression/MinLZSIMDBlock.h -- "Returns the size of the
-- block, or 0 if the block would not be at least `MIN_SAVING` bytes smaller than the data (the caller stores
-- the data in another way then)".

SET enable_minlz_codec = 1;

DROP TABLE IF EXISTS t_minlz_tiny_block;
DROP TABLE IF EXISTS t_minlz_kept_block;

-- One row of fixed strings around the size of the smallest block: in a wide part every column of one row
-- is one block of exactly the size of its values, so the sizes 64 to 69 are reached one by one.
CREATE TABLE t_minlz_tiny_block
(
    id UInt8,
    f64 FixedString(64) CODEC(MinLZ(7)),
    f65 FixedString(65) CODEC(MinLZ(4)),
    f66 FixedString(66) CODEC(MinLZ(5)),
    f67 FixedString(67) CODEC(MinLZ(6)),
    f68 FixedString(68) CODEC(MinLZ(7)),
    f69 FixedString(69) CODEC(MinLZ(7))
)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_compress_block_size = 65536,
    max_compress_block_size = 1048576, index_granularity = 8192, ratio_of_defaults_for_sparse_serialization = 1;

INSERT INTO t_minlz_tiny_block
WITH repeat('abcdefgh', 9) AS v
SELECT 1, substring(v, 1, 64), substring(v, 1, 65), substring(v, 1, 66), substring(v, 1, 67), substring(v, 1, 68), substring(v, 1, 69);

WITH repeat('abcdefgh', 9) AS v
SELECT 'tiny', count(),
    min(f64 = substring(v, 1, 64)), min(f65 = substring(v, 1, 65)), min(f66 = substring(v, 1, 66)),
    min(f67 = substring(v, 1, 67)), min(f68 = substring(v, 1, 68)), min(f69 = substring(v, 1, 69))
FROM t_minlz_tiny_block;

-- The same levels on data whose blocks are large enough to be kept: the values come back as they were written.
CREATE TABLE t_minlz_kept_block
(
    id UInt32,
    s4 String CODEC(MinLZ(4)),
    s5 String CODEC(MinLZ(5)),
    s6 String CODEC(MinLZ(6)),
    s7 String CODEC(MinLZ(7))
)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_compress_block_size = 65536,
    max_compress_block_size = 1048576, index_granularity = 8192, ratio_of_defaults_for_sparse_serialization = 1;

INSERT INTO t_minlz_kept_block
SELECT number, s, s, s, s
FROM (SELECT number, concat('row-', toString(number % 7919), '-', hex(cityHash64(number) % 4096)) AS s FROM numbers(12000));

SELECT 'kept', count(),
    sum(cityHash64(s4)) = (SELECT sum(cityHash64(concat('row-', toString(number % 7919), '-', hex(cityHash64(number) % 4096)))) FROM numbers(12000)),
    sum(cityHash64(s5)) = sum(cityHash64(s4)), sum(cityHash64(s6)) = sum(cityHash64(s4)), sum(cityHash64(s7)) = sum(cityHash64(s4))
FROM t_minlz_kept_block;

DROP TABLE t_minlz_tiny_block;
DROP TABLE t_minlz_kept_block;
