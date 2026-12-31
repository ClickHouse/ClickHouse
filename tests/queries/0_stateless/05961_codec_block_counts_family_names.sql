CREATE TABLE t
(
    d UInt64,
    x Int32 CODEC(Delta, ZSTD(5))
)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS default_compression_codec = 'ZSTD(3)', min_bytes_for_wide_part = 0;

-- Non-default values, so that no column is written sparse.
INSERT INTO t VALUES (1, 1);

SELECT column, codec_block_counts FROM mergeTreeCodecBlockCounts(currentDatabase(), t) ORDER BY column;
