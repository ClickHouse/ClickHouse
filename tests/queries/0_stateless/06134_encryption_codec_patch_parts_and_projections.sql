-- Tags: no-fasttest
-- no-fasttest: AES_128_GCM_SIV depends on OpenSSL.
-- Random settings limits: force_primary_key_reverse_order=(0, 0)
-- force_primary_key_reverse_order: the patch partition ids below hash the sorting key of the table.

-- Patch parts and projection parts get the codecs declared for the columns they store, without the codecs that
-- interpret the values, so an encrypted column stays encrypted there.

SET enable_lightweight_update = 1;
SET mutations_sync = 1, alter_sync = 1;
SET enable_subcolumn_codecs = 1;

DROP TABLE IF EXISTS t_patch SYNC;
DROP TABLE IF EXISTS t_patch_rename SYNC;
DROP TABLE IF EXISTS t_proj SYNC;
DROP TABLE IF EXISTS t_proj_reserved SYNC;

SELECT 'patch parts, written and merged';

CREATE TABLE t_patch
(
    id UInt64,
    secret String CODEC(AES_128_GCM_SIV),
    plain String,
    n UInt64 CODEC(Delta, ZSTD(1)),
    dd UInt64 CODEC(DoubleDelta)
)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, default_compression_codec = 'LZ4', enable_adaptive_codec_selection = 0,
         enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v2',
         max_bytes_to_merge_at_max_space_in_pool = 1;

INSERT INTO t_patch SELECT number, 'TOPSECRET-' || toString(number % 10), 'PLAIN-' || toString(number % 10), number, number FROM numbers(10000);
UPDATE t_patch SET secret = 'UPD-' || toString(id % 10), plain = 'UPD', n = n + 1, dd = dd + 1 WHERE id % 2 = 0;
UPDATE t_patch SET secret = 'UPD-' || toString(id % 10), plain = 'UPD', n = n + 2, dd = dd + 2 WHERE id % 3 = 0;

-- The codecs of the values streams. `DoubleDelta` interprets the values and leaves nothing, so the patches use their
-- default; `_block_offset` keeps its own codec.
SELECT startsWith(part_name, 'patch-') AS is_patch, column, groupUniqArrayArray(mapKeys(codec_block_counts)) AS codecs
FROM mergeTreeCodecBlockCounts(currentDatabase(), t_patch)
WHERE column IN ('secret', 'plain', 'n', 'dd', '_block_offset') AND substream = column
GROUP BY is_patch, column ORDER BY is_patch, column;

OPTIMIZE TABLE t_patch PARTITION ID 'patch-70b7df3711b17e9edc56c3c2ff608bda-all' FINAL SETTINGS optimize_throw_if_noop = 1;

SELECT 'merged patch';
SELECT column, groupUniqArrayArray(mapKeys(codec_block_counts)) AS codecs
FROM mergeTreeCodecBlockCounts(currentDatabase(), t_patch)
WHERE startsWith(part_name, 'patch-') AND column IN ('secret', 'plain', 'n', 'dd', '_block_offset') AND substream = column
GROUP BY column ORDER BY column;

SELECT count(), countIf(startsWith(secret, 'UPD-')), countIf(plain = 'UPD'), sum(n), sum(dd) FROM t_patch SETTINGS apply_patch_parts = 1;
OPTIMIZE TABLE t_patch FINAL;
SELECT count(), countIf(startsWith(secret, 'UPD-')), countIf(plain = 'UPD'), sum(n), sum(dd) FROM t_patch SETTINGS apply_patch_parts = 0;

SELECT 'patch parts merged after a rename';

CREATE TABLE t_patch_rename
(
    id UInt64,
    secret String CODEC(AES_128_GCM_SIV)
)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, default_compression_codec = 'LZ4', enable_adaptive_codec_selection = 0,
         enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v2',
         max_bytes_to_merge_at_max_space_in_pool = 1;

INSERT INTO t_patch_rename SELECT number, 'TOPSECRET-' || toString(number % 10) FROM numbers(10000);
UPDATE t_patch_rename SET secret = 'UPD-' || toString(id % 10) WHERE id % 2 = 0;
UPDATE t_patch_rename SET secret = 'UPD-' || toString(id % 10) WHERE id % 3 = 0;

ALTER TABLE t_patch_rename RENAME COLUMN secret TO secret_renamed;

-- The merged patch keeps the old name of the column.
OPTIMIZE TABLE t_patch_rename PARTITION ID 'patch-f2457f8fa88d539f51ea71138e69fd57-all' FINAL SETTINGS optimize_throw_if_noop = 1;

SELECT startsWith(part_name, 'patch-') AS is_patch, column,
    min(notEmpty(codec_block_counts) AND arrayAll(k -> position(k, 'AES') > 0, mapKeys(codec_block_counts))) AS encrypted
FROM mergeTreeCodecBlockCounts(currentDatabase(), t_patch_rename)
WHERE column IN ('secret', 'secret_renamed')
GROUP BY is_patch, column ORDER BY is_patch, column;

SELECT count(), countIf(startsWith(secret_renamed, 'UPD-')) FROM t_patch_rename SETTINGS apply_patch_parts = 1;

SELECT 'projections';

CREATE TABLE t_proj
(
    id UInt64,
    secret String CODEC(AES_128_GCM_SIV),
    plain String,
    PROJECTION p (SELECT secret, plain, id ORDER BY plain, id),
    PROJECTION a (SELECT secret, count() GROUP BY secret)
)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, default_compression_codec = 'LZ4', enable_adaptive_codec_selection = 0;

INSERT INTO t_proj SELECT number, 'TOPSECRET-' || toString(number % 1000), 'PLAIN-' || toString(number % 1000) FROM numbers(10000);

-- An encrypted column does not compress, the same values with `LZ4` do.
SELECT 'main' AS kind, column, min(column_data_compressed_bytes >= column_data_uncompressed_bytes) AS not_compressed
FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_proj' AND active AND column IN ('secret', 'plain')
GROUP BY column ORDER BY column;

SELECT name AS projection, column, min(column_data_compressed_bytes >= column_data_uncompressed_bytes) AS not_compressed
FROM system.projection_parts_columns
WHERE database = currentDatabase() AND table = 't_proj' AND active AND column IN ('secret', 'plain')
GROUP BY projection, column ORDER BY projection, column;

SELECT count() FROM t_proj WHERE plain = 'PLAIN-7' SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT secret, count() FROM t_proj WHERE secret IN ('TOPSECRET-7', 'TOPSECRET-77') GROUP BY secret ORDER BY secret
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
CHECK TABLE t_proj SETTINGS check_query_single_value_result = 1;

SELECT 'codec that interprets the values, on a column named like a system column of patch parts';

SET allow_reserved_column_names = 1;
CREATE TABLE t_proj_reserved
(
    id UInt64,
    _part Float64 CODEC(Gorilla, AES_128_GCM_SIV),
    PROJECTION p (SELECT _part, id ORDER BY _part)
)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, default_compression_codec = 'LZ4', enable_adaptive_codec_selection = 0;
SET allow_reserved_column_names = 0;

INSERT INTO t_proj_reserved SELECT number, (number % 1000) / 8 FROM numbers(10000);

-- If the projection kept `Gorilla`, the sorted values would compress.
SELECT name AS projection, column, min(column_data_compressed_bytes >= column_data_uncompressed_bytes) AS not_compressed
FROM system.projection_parts_columns
WHERE database = currentDatabase() AND table = 't_proj_reserved' AND active AND column = '_part'
GROUP BY projection, column;

SELECT count() FROM t_proj_reserved WHERE _part = 12.5 SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

DROP TABLE t_patch SYNC;
DROP TABLE t_patch_rename SYNC;
DROP TABLE t_proj SYNC;
DROP TABLE t_proj_reserved SYNC;
