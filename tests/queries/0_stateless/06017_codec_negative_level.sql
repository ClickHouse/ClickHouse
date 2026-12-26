-- A negative level of `ZSTD` and `LZ4HC` is shown as it was written, not as a huge unsigned number.

DROP TABLE IF EXISTS t_codec_negative_level;
CREATE TABLE t_codec_negative_level
(
    a UInt64 CODEC(ZSTD(-5)),
    b UInt64 CODEC(LZ4HC(-3)),
    c UInt64 CODEC(Delta, ZSTD(-1)),
    d UInt64 CODEC(ZSTD(-7, 24)),
    e UInt64 CODEC(ZSTD(3)),
    f UInt64 CODEC(LZ4HC(0)),
    g UInt64
)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS default_compression_codec = 'ZSTD(-2)';

SHOW CREATE TABLE t_codec_negative_level;
SELECT name, compression_codec FROM system.columns
WHERE database = currentDatabase() AND table = 't_codec_negative_level' ORDER BY name;

INSERT INTO t_codec_negative_level SELECT number, number, number, number, number, number, number FROM numbers(1000);
SELECT default_compression_codec FROM system.parts
WHERE database = currentDatabase() AND table = 't_codec_negative_level' AND active;

DETACH TABLE t_codec_negative_level;
ATTACH TABLE t_codec_negative_level;
SHOW CREATE TABLE t_codec_negative_level;
SELECT sum(a), sum(b), sum(c), sum(d), sum(e), sum(f), sum(g) FROM t_codec_negative_level;
DROP TABLE t_codec_negative_level;

-- The text that earlier versions stored is the same level.
DROP TABLE IF EXISTS t_codec_negative_level_stored;
CREATE TABLE t_codec_negative_level_stored
(
    a UInt64 CODEC(ZSTD(18446744073709551611)),
    b UInt64 CODEC(LZ4HC(18446744073709551613)),
    c UInt64
)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS default_compression_codec = 'ZSTD(18446744073709551611)';
SHOW CREATE TABLE t_codec_negative_level_stored;
INSERT INTO t_codec_negative_level_stored VALUES (1, 2, 3);
SELECT default_compression_codec FROM system.parts
WHERE database = currentDatabase() AND table = 't_codec_negative_level_stored' AND active;
SELECT * FROM t_codec_negative_level_stored;
DROP TABLE t_codec_negative_level_stored;

-- The checksums of a Compact part depend on the codec hashes, and replicas of different versions compare them:
-- the hash below is the one earlier versions give this part.
DROP TABLE IF EXISTS t_codec_negative_level_checksum;
CREATE TABLE t_codec_negative_level_checksum
(
    a UInt64 CODEC(ZSTD(-11)),
    b UInt64 CODEC(LZ4HC(-4)),
    c UInt64 CODEC(ZSTD(3))
)
ENGINE = MergeTree ORDER BY a
SETTINGS min_bytes_for_wide_part = '10G', min_rows_for_wide_part = 1000000000, index_granularity_bytes = '10Mi',
    compress_marks = 0, compress_primary_key = 0, ratio_of_defaults_for_sparse_serialization = 1,
    enable_block_number_column = 0, enable_block_offset_column = 0, auto_statistics_types = '',
    add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_codec_negative_level_checksum SELECT number, number + 1, number + 2 FROM numbers(1000);
OPTIMIZE TABLE t_codec_negative_level_checksum FINAL;
SELECT part_type, uncompressed_hash_of_compressed_files FROM system.parts
WHERE database = currentDatabase() AND table = 't_codec_negative_level_checksum' AND active;
DROP TABLE t_codec_negative_level_checksum;
