-- Tags: no-fasttest
-- Tag no-fasttest: `AES_128_GCM_SIV` needs OpenSSL.

-- A default codec that selects a floating-point codec for the data type adds only its generic and encryption codecs behind
-- another codec: a floating-point codec needs the values of the column, not the output of the previous codec.

DROP TABLE IF EXISTS t_default_alp, t_default_alp_lz4, t_default_fpc, t_default_alp_encrypted;

SELECT '-- FirstApplicable(ALP, ZSTD(3))';

CREATE TABLE t_default_alp
(
    f Float64,
    a Float64 CODEC(ALP, Default),
    d Float64 CODEC(Delta, Default),
    u UInt64 CODEC(Delta, Default)
)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, enable_adaptive_codec_selection = 0, ratio_of_defaults_for_sparse_serialization = 1, serialization_info_version = 'with_types', string_serialization_version = 'with_size_stream', nullable_serialization_version = 'basic',
    default_compression_codec = 'FirstApplicable(ALP, ZSTD(3))';

INSERT INTO t_default_alp SELECT number / 10, number / 10, number / 10, number * 3 FROM numbers(1000);
INSERT INTO t_default_alp SELECT number / 10, number / 10, number / 10, number * 3 FROM numbers(1000);
OPTIMIZE TABLE t_default_alp FINAL;

SELECT count(), round(sum(f), 3), round(sum(a), 3), round(sum(d), 3), sum(u) FROM t_default_alp;

SELECT column, mapKeys(codec_block_counts)
FROM mergeTreeCodecBlockCounts(currentDatabase(), t_default_alp)
WHERE column IN ('f', 'a', 'd', 'u')
ORDER BY column;

SELECT '-- FirstApplicable(Multiple(ALP, LZ4), ZSTD(3))';

CREATE TABLE t_default_alp_lz4
(
    f Float64,
    a Float64 CODEC(ALP, Default),
    d Float64 CODEC(Delta, Default),
    u UInt64 CODEC(Delta, Default)
)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, enable_adaptive_codec_selection = 0, ratio_of_defaults_for_sparse_serialization = 1, serialization_info_version = 'with_types', string_serialization_version = 'with_size_stream', nullable_serialization_version = 'basic',
    default_compression_codec = 'FirstApplicable(Multiple(ALP, LZ4), ZSTD(3))';

INSERT INTO t_default_alp_lz4 SELECT number / 10, number / 10, number / 10, number * 3 FROM numbers(1000);
INSERT INTO t_default_alp_lz4 SELECT number / 10, number / 10, number / 10, number * 3 FROM numbers(1000);
OPTIMIZE TABLE t_default_alp_lz4 FINAL;

SELECT count(), round(sum(f), 3), round(sum(a), 3), round(sum(d), 3), sum(u) FROM t_default_alp_lz4;

SELECT column, mapKeys(codec_block_counts)
FROM mergeTreeCodecBlockCounts(currentDatabase(), t_default_alp_lz4)
WHERE column IN ('f', 'a', 'd', 'u')
ORDER BY column;

SELECT '-- FirstApplicable(FPC, ZSTD(3))';

CREATE TABLE t_default_fpc
(
    f Float64,
    a Float64 CODEC(ALP, Default),
    d Float64 CODEC(Delta, Default),
    u UInt64 CODEC(Delta, Default)
)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, enable_adaptive_codec_selection = 0, ratio_of_defaults_for_sparse_serialization = 1, serialization_info_version = 'with_types', string_serialization_version = 'with_size_stream', nullable_serialization_version = 'basic',
    default_compression_codec = 'FirstApplicable(FPC, ZSTD(3))';

INSERT INTO t_default_fpc SELECT number / 10, number / 10, number / 10, number * 3 FROM numbers(1000);
INSERT INTO t_default_fpc SELECT number / 10, number / 10, number / 10, number * 3 FROM numbers(1000);
OPTIMIZE TABLE t_default_fpc FINAL;

SELECT count(), round(sum(f), 3), round(sum(a), 3), round(sum(d), 3), sum(u) FROM t_default_fpc;

SELECT column, mapKeys(codec_block_counts)
FROM mergeTreeCodecBlockCounts(currentDatabase(), t_default_fpc)
WHERE column IN ('f', 'a', 'd', 'u')
ORDER BY column;

SELECT '-- FirstApplicable(Multiple(ALP, AES_128_GCM_SIV), ZSTD(3))';

CREATE TABLE t_default_alp_encrypted
(
    f Float64,
    a Float64 CODEC(ALP, Default),
    d Float64 CODEC(Delta, Default),
    u UInt64 CODEC(Delta, Default)
)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, enable_adaptive_codec_selection = 0, ratio_of_defaults_for_sparse_serialization = 1, serialization_info_version = 'with_types', string_serialization_version = 'with_size_stream', nullable_serialization_version = 'basic',
    default_compression_codec = 'FirstApplicable(Multiple(ALP, AES_128_GCM_SIV), ZSTD(3))';

INSERT INTO t_default_alp_encrypted SELECT number / 10, number / 10, number / 10, number * 3 FROM numbers(1000);
INSERT INTO t_default_alp_encrypted SELECT number / 10, number / 10, number / 10, number * 3 FROM numbers(1000);
OPTIMIZE TABLE t_default_alp_encrypted FINAL;

SELECT count(), round(sum(f), 3), round(sum(a), 3), round(sum(d), 3), sum(u) FROM t_default_alp_encrypted;

SELECT column, mapKeys(codec_block_counts)
FROM mergeTreeCodecBlockCounts(currentDatabase(), t_default_alp_encrypted)
WHERE column IN ('f', 'a', 'd', 'u')
ORDER BY column;

DROP TABLE t_default_alp, t_default_alp_lz4, t_default_fpc, t_default_alp_encrypted;
