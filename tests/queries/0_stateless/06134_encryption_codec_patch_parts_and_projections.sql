-- Tags: no-fasttest
-- no-fasttest: AES_128_GCM_SIV depends on OpenSSL, SZ3 on the sz3 library.
-- Random settings limits: force_primary_key_reverse_order=(0, 0)
-- force_primary_key_reverse_order: the patch partition ids below hash the sorting key of the table.

-- A column declared with an encryption codec must be encrypted in patch parts and in projection parts too.

SET enable_lightweight_update = 1;
SET mutations_sync = 1, alter_sync = 1;

DROP TABLE IF EXISTS t_patch SYNC;
DROP TABLE IF EXISTS t_patch_rename SYNC;
DROP TABLE IF EXISTS t_patch_type SYNC;
DROP TABLE IF EXISTS t_patch_v1 SYNC;
DROP TABLE IF EXISTS t_patch_key SYNC;
DROP TABLE IF EXISTS t_patch_sub_type SYNC;
DROP TABLE IF EXISTS t_patch_alter SYNC;
DROP TABLE IF EXISTS t_proj SYNC;
DROP TABLE IF EXISTS t_dynamic SYNC;
DROP TABLE IF EXISTS t_dynamic_key SYNC;
DROP TABLE IF EXISTS t_sz3_patch SYNC;
DROP TABLE IF EXISTS t_sz3_proj SYNC;
DROP TABLE IF EXISTS t_sz3_id SYNC;

SELECT 'patch parts, written and merged';

CREATE TABLE t_patch
(
    id UInt64,
    secret String CODEC(AES_128_GCM_SIV),
    plain String,
    tup Tuple(a UInt32, b UInt64) CODEC(Delta, LZ4, AES_128_GCM_SIV),
    dflt String CODEC(Default, AES_128_GCM_SIV),
    fa UInt64 CODEC(FirstApplicable(Multiple(T64, LZ4, AES_128_GCM_SIV), ZSTD(3)))
)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, default_compression_codec = 'LZ4', enable_adaptive_codec_selection = 0,
         enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v2',
         max_bytes_to_merge_at_max_space_in_pool = 1;

INSERT INTO t_patch SELECT number, 'TOPSECRET-' || toString(number % 10), 'PLAIN-' || toString(number % 10),
    (toUInt32(number + 1), number + 1), 'TOPSECRET-' || toString(number % 10), number + 1 FROM numbers(100000);

UPDATE t_patch SET secret = 'UPD-' || toString(id % 10), tup = (toUInt32(id + 2), id + 2), dflt = 'UPD-' || toString(id % 10), fa = id + 2 WHERE id % 2 = 0;
UPDATE t_patch SET secret = 'UPD-' || toString(id % 10), tup = (toUInt32(id + 3), id + 3), dflt = 'UPD-' || toString(id % 10), fa = id + 3 WHERE id % 3 = 0;

-- 1 when every block of every substream of the column is encrypted.
SELECT startsWith(part_name, 'patch-') AS is_patch, column,
    min(notEmpty(codec_block_counts) AND arrayAll(k -> position(k, 'AES') > 0, mapKeys(codec_block_counts))) AS encrypted
FROM mergeTreeCodecBlockCounts(currentDatabase(), t_patch)
WHERE column IN ('secret', 'plain', 'tup', 'dflt', 'fa')
GROUP BY is_patch, column ORDER BY is_patch, column;

-- `Default` is resolved in the patch parts as in the main part.
SELECT startsWith(part_name, 'patch-') AS is_patch, groupUniqArrayArray(mapKeys(codec_block_counts)) AS codecs
FROM mergeTreeCodecBlockCounts(currentDatabase(), t_patch)
WHERE column = 'dflt'
GROUP BY is_patch ORDER BY is_patch;

OPTIMIZE TABLE t_patch PARTITION ID 'patch-9715304069f42a04f5e8705e61436856-all' FINAL SETTINGS optimize_throw_if_noop = 1;

SELECT 'merged patch';
SELECT column, min(notEmpty(codec_block_counts) AND arrayAll(k -> position(k, 'AES') > 0, mapKeys(codec_block_counts))) AS encrypted
FROM mergeTreeCodecBlockCounts(currentDatabase(), t_patch)
WHERE startsWith(part_name, 'patch-') AND column IN ('secret', 'tup', 'dflt', 'fa')
GROUP BY column ORDER BY column;

SELECT count(), countIf(startsWith(secret, 'UPD-')), countIf(startsWith(dflt, 'UPD-')), sum(tup.a), sum(tup.b), sum(fa)
FROM t_patch SETTINGS apply_patch_parts = 1;
OPTIMIZE TABLE t_patch FINAL;
SELECT count(), countIf(startsWith(secret, 'UPD-')), countIf(startsWith(dflt, 'UPD-')), sum(tup.a), sum(tup.b), sum(fa)
FROM t_patch SETTINGS apply_patch_parts = 0;
CHECK TABLE t_patch SETTINGS check_query_single_value_result = 1;

SELECT 'patch parts merged after a rename';

CREATE TABLE t_patch_rename
(
    id UInt64,
    secret String CODEC(AES_128_GCM_SIV),
    plain String
)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, default_compression_codec = 'LZ4', enable_adaptive_codec_selection = 0,
         enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v2',
         max_bytes_to_merge_at_max_space_in_pool = 1;

INSERT INTO t_patch_rename SELECT number, 'TOPSECRET-' || toString(number % 10), 'PLAIN-' || toString(number % 10) FROM numbers(100000);
UPDATE t_patch_rename SET secret = 'UPD-' || toString(id % 10) WHERE id % 2 = 0;
UPDATE t_patch_rename SET secret = 'UPD-' || toString(id % 10) WHERE id % 3 = 0;

ALTER TABLE t_patch_rename RENAME COLUMN secret TO secret_renamed;

-- The merged patch keeps the old name of the column.
OPTIMIZE TABLE t_patch_rename PARTITION ID 'patch-f2457f8fa88d539f51ea71138e69fd57-all' FINAL SETTINGS optimize_throw_if_noop = 1;

SELECT startsWith(part_name, 'patch-') AS is_patch, column,
    min(notEmpty(codec_block_counts) AND arrayAll(k -> position(k, 'AES') > 0, mapKeys(codec_block_counts))) AS encrypted
FROM mergeTreeCodecBlockCounts(currentDatabase(), t_patch_rename)
WHERE column IN ('secret', 'secret_renamed', 'plain')
GROUP BY is_patch, column ORDER BY is_patch, column;

SELECT count(), countIf(startsWith(secret_renamed, 'UPD-')) FROM t_patch_rename SETTINGS apply_patch_parts = 1;

SELECT 'patch parts merged after a type change';

CREATE TABLE t_patch_type
(
    id UInt64,
    v String CODEC(LZ4, AES_128_GCM_SIV)
)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, default_compression_codec = 'LZ4', enable_adaptive_codec_selection = 0,
         enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v2',
         max_bytes_to_merge_at_max_space_in_pool = 1;

INSERT INTO t_patch_type SELECT number, toString(number) FROM numbers(100000);
UPDATE t_patch_type SET v = toString(id + 1000000) WHERE id % 2 = 0;
UPDATE t_patch_type SET v = toString(id + 2000000) WHERE id % 3 = 0;

-- `T64` does not apply to the `String` values that the patches keep.
ALTER TABLE t_patch_type MODIFY COLUMN v UInt64 CODEC(T64, LZ4, AES_128_GCM_SIV);

OPTIMIZE TABLE t_patch_type PARTITION ID 'patch-c440c78b8bfaf24a9dc30decc3f3fbb9-all' FINAL SETTINGS optimize_throw_if_noop = 1;

SELECT startsWith(part_name, 'patch-') AS is_patch, column,
    min(notEmpty(codec_block_counts) AND arrayAll(k -> position(k, 'AES') > 0, mapKeys(codec_block_counts))) AS encrypted
FROM mergeTreeCodecBlockCounts(currentDatabase(), t_patch_type)
WHERE column = 'v'
GROUP BY is_patch, column ORDER BY is_patch, column;

SELECT count(), countIf(v >= 2000000), countIf(v >= 1000000 AND v < 2000000), sum(v) FROM t_patch_type SETTINGS apply_patch_parts = 1;

SELECT 'patch parts v1';

CREATE TABLE t_patch_v1
(
    id UInt64,
    secret String CODEC(AES_128_GCM_SIV)
)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, default_compression_codec = 'LZ4', enable_adaptive_codec_selection = 0,
         enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v1',
         max_bytes_to_merge_at_max_space_in_pool = 1;

INSERT INTO t_patch_v1 SELECT number, 'TOPSECRET-' || toString(number % 10) FROM numbers(100000);
UPDATE t_patch_v1 SET secret = 'UPD-' || toString(id % 10) WHERE id % 2 = 0;

SELECT startsWith(part_name, 'patch-') AS is_patch, column,
    min(notEmpty(codec_block_counts) AND arrayAll(k -> position(k, 'AES') > 0, mapKeys(codec_block_counts))) AS encrypted
FROM mergeTreeCodecBlockCounts(currentDatabase(), t_patch_v1)
WHERE column = 'secret'
GROUP BY is_patch, column ORDER BY is_patch, column;

SELECT count(), countIf(startsWith(secret, 'UPD-')) FROM t_patch_v1 SETTINGS apply_patch_parts = 1;

SELECT 'patch parts, sorting key subcolumns';

SET enable_subcolumn_codecs = 1;

CREATE TABLE t_patch_key
(
    id UInt64,
    p Tuple(a String, b String) CODEC(AES_128_GCM_SIV),
    q Tuple(a String, b String),
    v String,
    CODEC q.a (AES_128_GCM_SIV)
)
ENGINE = MergeTree ORDER BY (p.a, q.a, id)
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, default_compression_codec = 'LZ4', enable_adaptive_codec_selection = 0,
         enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v2',
         max_bytes_to_merge_at_max_space_in_pool = 1;

INSERT INTO t_patch_key SELECT number, ('KEYSECRET-' || toString(number % 10), 'B'), ('KEYSECRET-' || toString(number % 10), 'B'), 'V'
FROM numbers(100000);
UPDATE t_patch_key SET v = 'UPD' WHERE id % 2 = 0;
UPDATE t_patch_key SET v = 'UPD2' WHERE id % 3 = 0;

-- The patches store the subcolumns of the sorting key as columns of their own.
SELECT column, min(notEmpty(codec_block_counts) AND arrayAll(k -> position(k, 'AES') > 0, mapKeys(codec_block_counts))) AS encrypted
FROM mergeTreeCodecBlockCounts(currentDatabase(), t_patch_key)
WHERE startsWith(part_name, 'patch-') AND column IN ('p.a', 'q.a', 'v')
GROUP BY column ORDER BY column;

OPTIMIZE TABLE t_patch_key PARTITION ID 'patch-6fb425c07acc66060475ec0ed88206ad-all' FINAL SETTINGS optimize_throw_if_noop = 1;

SELECT 'merged patch';
SELECT column, min(notEmpty(codec_block_counts) AND arrayAll(k -> position(k, 'AES') > 0, mapKeys(codec_block_counts))) AS encrypted
FROM mergeTreeCodecBlockCounts(currentDatabase(), t_patch_key)
WHERE startsWith(part_name, 'patch-') AND column IN ('p.a', 'q.a', 'v')
GROUP BY column ORDER BY column;

SELECT count(), countIf(v = 'UPD'), countIf(v = 'UPD2'), countIf(p.a = q.a) FROM t_patch_key SETTINGS apply_patch_parts = 1;

SELECT 'patch parts merged after a type change renamed a tuple element';

CREATE TABLE t_patch_sub_type
(
    id UInt64,
    p Tuple(x String, y String),
    CODEC p.x (AES_128_GCM_SIV)
)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, default_compression_codec = 'LZ4', enable_adaptive_codec_selection = 0,
         enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v2',
         max_bytes_to_merge_at_max_space_in_pool = 1;

INSERT INTO t_patch_sub_type SELECT number, ('SECRET-' || toString(number % 10), 'Y') FROM numbers(100000);
UPDATE t_patch_sub_type SET p = ('UPD-' || toString(id % 10), 'Y') WHERE id % 2 = 0;
UPDATE t_patch_sub_type SET p = ('UPD2-' || toString(id % 10), 'Y') WHERE id % 3 = 0;

ALTER TABLE t_patch_sub_type MODIFY COLUMN p.x REMOVE CODEC;
ALTER TABLE t_patch_sub_type MODIFY COLUMN p Tuple(z String, y String);
ALTER TABLE t_patch_sub_type MODIFY COLUMN p.z CODEC(AES_128_GCM_SIV);

OPTIMIZE TABLE t_patch_sub_type PARTITION ID 'patch-8058eab93cf6802a67257d2d8fd30347-all' FINAL SETTINGS optimize_throw_if_noop = 1;

-- The merged patch keeps the type of its sources, which has no `p.z`.
SELECT min(notEmpty(codec_block_counts) AND arrayAll(k -> position(k, 'AES') > 0, mapKeys(codec_block_counts))) AS encrypted
FROM mergeTreeCodecBlockCounts(currentDatabase(), t_patch_sub_type)
WHERE startsWith(part_name, 'patch-') AND column = 'p' AND startsWith(substream, 'p%2Ex');

SELECT count(), countIf(p.y = 'Y') FROM t_patch_sub_type SETTINGS apply_patch_parts = 1;

SELECT 'patch parts written before and after the codec is added';

CREATE TABLE t_patch_alter
(
    id UInt64,
    secret String
)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, default_compression_codec = 'LZ4', enable_adaptive_codec_selection = 0,
         enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v2',
         max_bytes_to_merge_at_max_space_in_pool = 1;

INSERT INTO t_patch_alter SELECT number, 'TOPSECRET-' || toString(number % 10) FROM numbers(100000);
UPDATE t_patch_alter SET secret = 'UPD-' || toString(id % 10) WHERE id % 2 = 0;
ALTER TABLE t_patch_alter MODIFY COLUMN secret String CODEC(AES_128_GCM_SIV);
UPDATE t_patch_alter SET secret = 'UPD2-' || toString(id % 10) WHERE id % 3 = 0;

-- The old patch has no encrypted blocks, the new one has only encrypted blocks.
SELECT patch_number, min(arrayAll(k -> position(k, 'AES') > 0, mapKeys(codec_block_counts))) AS encrypted,
    max(arrayExists(k -> position(k, 'AES') > 0, mapKeys(codec_block_counts))) AS any_encrypted
FROM
(
    SELECT dense_rank() OVER (ORDER BY part_name) AS patch_number, codec_block_counts
    FROM mergeTreeCodecBlockCounts(currentDatabase(), t_patch_alter)
    WHERE startsWith(part_name, 'patch-') AND column = 'secret'
)
GROUP BY patch_number ORDER BY patch_number;

SELECT count(), countIf(startsWith(secret, 'UPD-')), countIf(startsWith(secret, 'UPD2-')) FROM t_patch_alter SETTINGS apply_patch_parts = 1;

OPTIMIZE TABLE t_patch_alter PARTITION ID 'patch-f2457f8fa88d539f51ea71138e69fd57-all' FINAL SETTINGS optimize_throw_if_noop = 1;

SELECT column, min(notEmpty(codec_block_counts) AND arrayAll(k -> position(k, 'AES') > 0, mapKeys(codec_block_counts))) AS encrypted
FROM mergeTreeCodecBlockCounts(currentDatabase(), t_patch_alter)
WHERE startsWith(part_name, 'patch-') AND column = 'secret'
GROUP BY column;

SELECT count(), countIf(startsWith(secret, 'UPD-')), countIf(startsWith(secret, 'UPD2-')) FROM t_patch_alter SETTINGS apply_patch_parts = 1;

SELECT 'projections';

CREATE TABLE t_proj
(
    id UInt64,
    secret String CODEC(AES_128_GCM_SIV),
    plain String,
    tup Tuple(a UInt32, b UInt64) CODEC(Delta, LZ4, AES_128_GCM_SIV),
    PROJECTION p (SELECT secret, plain, tup, id ORDER BY plain, id),
    PROJECTION a (SELECT secret, count() GROUP BY secret)
)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, default_compression_codec = 'LZ4', enable_adaptive_codec_selection = 0;

INSERT INTO t_proj SELECT number, 'TOPSECRET-' || toString(number % 1000), 'PLAIN-' || toString(number % 1000),
    (toUInt32(number + 1), number + 1) FROM numbers(100000);

-- An encrypted column does not compress, the same values with `LZ4` do.
SELECT 'main' AS kind, column, min(column_data_compressed_bytes >= column_data_uncompressed_bytes) AS not_compressed
FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_proj' AND active AND column IN ('secret', 'plain')
GROUP BY column ORDER BY column;

SELECT name AS projection, column, min(column_data_compressed_bytes >= column_data_uncompressed_bytes) AS not_compressed
FROM system.projection_parts_columns
WHERE database = currentDatabase() AND table = 't_proj' AND active AND column IN ('secret', 'plain')
GROUP BY projection, column ORDER BY projection, column;

SELECT count(), sum(tup.a), sum(tup.b) FROM t_proj WHERE plain = 'PLAIN-7' SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT secret, count() FROM t_proj WHERE secret IN ('TOPSECRET-7', 'TOPSECRET-77') GROUP BY secret ORDER BY secret
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

INSERT INTO t_proj SELECT number, 'TOPSECRET-' || toString(number % 1000), 'PLAIN-' || toString(number % 1000),
    (toUInt32(number + 1), number + 1) FROM numbers(100000, 100000);
OPTIMIZE TABLE t_proj FINAL;

SELECT name AS projection, column, min(column_data_compressed_bytes >= column_data_uncompressed_bytes) AS not_compressed
FROM system.projection_parts_columns
WHERE database = currentDatabase() AND table = 't_proj' AND active AND column IN ('secret', 'plain')
GROUP BY projection, column ORDER BY projection, column;

SELECT count(), sum(tup.a), sum(tup.b) FROM t_proj WHERE plain = 'PLAIN-7' SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT secret, count() FROM t_proj WHERE secret IN ('TOPSECRET-7', 'TOPSECRET-77') GROUP BY secret ORDER BY secret
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
CHECK TABLE t_proj SETTINGS check_query_single_value_result = 1;

SELECT 'Dynamic and JSON';

-- `FirstApplicable` selects the codec for the type of each value, so the codec of the streams depends on the data.
CREATE TABLE t_dynamic
(
    id UInt64,
    d Dynamic CODEC(FirstApplicable(Multiple(GCD, AES_128_GCM_SIV), ZSTD(3))),
    j JSON CODEC(FirstApplicable(Multiple(T64, LZ4, AES_128_GCM_SIV), ZSTD(3))),
    m Map(String, String) CODEC(FirstApplicable(Multiple(T64, LZ4, AES_128_GCM_SIV), ZSTD(3))),
    PROJECTION p (SELECT id, d ORDER BY id)
)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, default_compression_codec = 'LZ4', enable_adaptive_codec_selection = 0,
         enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v2',
         max_bytes_to_merge_at_max_space_in_pool = 1;

INSERT INTO t_dynamic SELECT number, toUInt64(number % 10), toJSONString(map('a', number % 10)), map('k', toString(number % 10))
FROM numbers(100000);
UPDATE t_dynamic SET d = toUInt64(id % 7), j = toJSONString(map('a', id % 7)), m = map('k', toString(id % 7)) WHERE id % 2 = 0;
UPDATE t_dynamic SET d = toUInt64(id % 5), j = toJSONString(map('a', id % 5)), m = map('k', toString(id % 5)) WHERE id % 3 = 0;

SELECT startsWith(part_name, 'patch-') AS is_patch, substream, groupUniqArrayArray(mapKeys(codec_block_counts)) AS codecs
FROM mergeTreeCodecBlockCounts(currentDatabase(), t_dynamic)
WHERE substream IN ('d.UInt64', 'j.a.Int64')
GROUP BY is_patch, substream ORDER BY is_patch, substream;

-- No stream of `m` has a type that selects the encrypting alternative, so the patches keep the part default.
SELECT startsWith(part_name, 'patch-') AS is_patch, groupUniqArrayArray(mapKeys(codec_block_counts)) AS codecs
FROM mergeTreeCodecBlockCounts(currentDatabase(), t_dynamic)
WHERE column = 'm'
GROUP BY is_patch ORDER BY is_patch;

OPTIMIZE TABLE t_dynamic PARTITION ID 'patch-a0d8776815e6bc4f45416408deb631cb-all' FINAL SETTINGS optimize_throw_if_noop = 1;

SELECT substream, groupUniqArrayArray(mapKeys(codec_block_counts)) AS codecs
FROM mergeTreeCodecBlockCounts(currentDatabase(), t_dynamic)
WHERE startsWith(part_name, 'patch-') AND substream IN ('d.UInt64', 'j.a.Int64')
GROUP BY substream ORDER BY substream;

-- `GCD` does not compress these values, `LZ4` does.
SELECT name AS projection, column, min(column_data_compressed_bytes >= column_data_uncompressed_bytes) AS not_compressed
FROM system.projection_parts_columns
WHERE database = currentDatabase() AND table = 't_dynamic' AND active AND column = 'd'
GROUP BY projection, column;

SELECT count(), sum(d::UInt64), sum(j.a::Int64) FROM t_dynamic SETTINGS apply_patch_parts = 1;
SELECT count() FROM t_dynamic WHERE id = 42 AND d::UInt64 = 2 AND m['k'] = '2' SETTINGS apply_patch_parts = 1;

-- A V2 patch stores the sorting key subcolumns as columns of their own, with the codec of their streams in the main part.
CREATE TABLE t_dynamic_key
(
    id UInt64,
    d Dynamic CODEC(FirstApplicable(Multiple(GCD, LZ4, AES_128_GCM_SIV), Multiple(Gorilla, LZ4, AES_256_GCM_SIV), ZSTD(3))),
    p Tuple(d Dynamic),
    v UInt64,
    CODEC p.d (FirstApplicable(Multiple(GCD, LZ4, AES_128_GCM_SIV), Multiple(Gorilla, LZ4, AES_256_GCM_SIV), ZSTD(3)))
)
ENGINE = MergeTree ORDER BY (d.Float64, p.d.Float64, id)
SETTINGS allow_nullable_key = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, default_compression_codec = 'LZ4',
         enable_adaptive_codec_selection = 0, enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v2',
         max_bytes_to_merge_at_max_space_in_pool = 1;

INSERT INTO t_dynamic_key SELECT number, toFloat64(number % 10) / 4, tuple(toFloat64(number % 10) / 4), number FROM numbers(100000);
UPDATE t_dynamic_key SET v = v + 1 WHERE id % 2 = 0;

SELECT startsWith(part_name, 'patch-') AS is_patch, column, groupUniqArrayArray(mapKeys(codec_block_counts)) AS codecs
FROM mergeTreeCodecBlockCounts(currentDatabase(), t_dynamic_key)
WHERE position(substream, 'Float64') > 0
GROUP BY is_patch, column ORDER BY is_patch, column;

SELECT count(), sum(v) FROM t_dynamic_key SETTINGS apply_patch_parts = 1;

SELECT 'lossy codec';

SET enable_sz3_codec = 1;

CREATE TABLE t_sz3_patch
(
    id UInt64,
    c Float64 CODEC(SZ3, AES_128_GCM_SIV)
)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, default_compression_codec = 'LZ4', enable_adaptive_codec_selection = 0,
         enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v2',
         max_bytes_to_merge_at_max_space_in_pool = 1;

INSERT INTO t_sz3_patch SELECT number, number / 7 FROM numbers(100000);
UPDATE t_sz3_patch SET c = id / 3 WHERE id % 2 = 0;

-- The patch is encrypted, without the lossy `SZ3`, so it keeps the exact values.
SELECT startsWith(part_name, 'patch-') AS is_patch,
    min(notEmpty(codec_block_counts) AND arrayAll(k -> position(k, 'AES') > 0, mapKeys(codec_block_counts))) AS encrypted,
    min(arrayAll(k -> position(k, 'SZ3') = 0, mapKeys(codec_block_counts))) AS no_sz3
FROM mergeTreeCodecBlockCounts(currentDatabase(), t_sz3_patch)
WHERE column = 'c'
GROUP BY is_patch ORDER BY is_patch;

SELECT countIf(c = id / 3) FROM t_sz3_patch WHERE id % 2 = 0 SETTINGS apply_patch_parts = 1;

-- A lossy codec is not allowed on a key column, so the projections must not get it.
CREATE TABLE t_sz3_proj
(
    id UInt64,
    c Float64 CODEC(SZ3, AES_128_GCM_SIV),
    PROJECTION p (SELECT c, id ORDER BY c),
    PROJECTION a (SELECT c, count() GROUP BY c)
)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, default_compression_codec = 'LZ4', enable_adaptive_codec_selection = 0;

INSERT INTO t_sz3_proj SELECT number, (number % 1000) / 8 FROM numbers(100000);

SELECT name AS projection, column, min(column_data_compressed_bytes >= column_data_uncompressed_bytes) AS not_compressed
FROM system.projection_parts_columns
WHERE database = currentDatabase() AND table = 't_sz3_proj' AND active AND column = 'c'
GROUP BY projection, column ORDER BY projection, column;

SELECT count() FROM t_sz3_proj WHERE c = 12.5 SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT c, count() FROM t_sz3_proj GROUP BY c ORDER BY c LIMIT 3 SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

-- No CHECK TABLE: it reports a checksum mismatch for every part with `SZ3`, see #111139.
ALTER TABLE t_sz3_proj ADD COLUMN x UInt8;

CREATE TABLE t_sz3_id
(
    id UInt64,
    c Float64 CODEC(SZ3, AES_128_GCM_SIV)
)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, default_compression_codec = 'LZ4', enable_adaptive_codec_selection = 0;

ALTER TABLE t_sz3_id ADD PROJECTION q (SELECT c, id ORDER BY c);

DROP TABLE t_patch SYNC;
DROP TABLE t_patch_rename SYNC;
DROP TABLE t_patch_type SYNC;
DROP TABLE t_patch_v1 SYNC;
DROP TABLE t_patch_key SYNC;
DROP TABLE t_patch_sub_type SYNC;
DROP TABLE t_patch_alter SYNC;
DROP TABLE t_proj SYNC;
DROP TABLE t_dynamic SYNC;
DROP TABLE t_dynamic_key SYNC;
DROP TABLE t_sz3_patch SYNC;
DROP TABLE t_sz3_proj SYNC;
DROP TABLE t_sz3_id SYNC;
