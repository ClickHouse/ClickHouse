-- Tags: no-fasttest, no-shared-merge-tree
-- no-fasttest: AES_128_GCM_SIV depends on OpenSSL.
-- no-shared-merge-tree: reads patches that MODIFY COLUMN made obsolete, which SharedMergeTree may remove before the merge.
-- Random settings limits: force_primary_key_reverse_order=(0, 0)
-- force_primary_key_reverse_order: the patch partition ids below hash the sorting key of the table.

-- Patch parts written before a type change and merged after it keep the codecs declared for the columns they store,
-- without the codecs that interpret the values, so an encrypted column stays encrypted there.

SET enable_lightweight_update = 1;
SET mutations_sync = 1, alter_sync = 1;
SET enable_subcolumn_codecs = 1;

DROP TABLE IF EXISTS t_patch_type SYNC;
DROP TABLE IF EXISTS t_patch_default SYNC;
DROP TABLE IF EXISTS t_patch_nested SYNC;

SELECT 'patch parts merged after a type change';

CREATE TABLE t_patch_type
(
    id UInt64,
    v String CODEC(LZ4, AES_128_GCM_SIV),
    w String CODEC(AES_128_GCM_SIV),
    e String CODEC(AES_128_GCM_SIV),
    u String,
    d UInt64 CODEC(FirstApplicable(Multiple(T64, LZ4, AES_128_GCM_SIV), ZSTD(3))),
    p Tuple(x String, y String),
    q Tuple(a String, z String),
    r Tuple(x UInt64, y Float64),
    CODEC p.x (AES_128_GCM_SIV),
    CODEC q.z (AES_128_GCM_SIV)
)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, enable_adaptive_codec_selection = 0,
         default_compression_codec = 'FirstApplicable(Multiple(ALP, LZ4, AES_128_GCM_SIV), ZSTD(3))',
         enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v2',
         max_bytes_to_merge_at_max_space_in_pool = 1;

INSERT INTO t_patch_type SELECT number, toString(number), toString(number), toString(number), toString(number), number, ('SECRET-' || toString(number % 10), 'Y'), ('A', 'SECRET-' || toString(number % 10)), (number, toFloat64(number)) FROM numbers(10000);
UPDATE t_patch_type SET v = toString(id + 1000000), w = toString(id + 1000000), e = toString(id + 1000000), u = toString(id + 1000000), d = id + 1000000, p = ('UPD-' || toString(id % 10), 'Y'), q = ('A', 'UPD-' || toString(id % 10)), r = (id + 1000000, toFloat64(id + 1000000)) WHERE id % 2 = 0;
UPDATE t_patch_type SET v = toString(id + 2000000), w = toString(id + 2000000), e = toString(id + 2000000), u = toString(id + 2000000), d = id + 2000000, p = ('UPD2-' || toString(id % 10), 'Y'), q = ('A', 'UPD2-' || toString(id % 10)), r = (id + 2000000, toFloat64(id + 2000000)) WHERE id % 3 = 0;

-- The patches keep the `String` values, for which `FirstApplicable`, also in the default codec of `e` and `u`, selects no
-- encryption or no alternative. They have no `p.z`, `q.aa`, `r.aa` and `r.bb`. `Dynamic` keeps the `UInt64` values in a
-- stream of their type.
ALTER TABLE t_patch_type MODIFY COLUMN v UInt64 CODEC(FirstApplicable(Multiple(T64, LZ4, AES_128_GCM_SIV), ZSTD(3)));
ALTER TABLE t_patch_type MODIFY COLUMN w UInt64 CODEC(FirstApplicable(T64), AES_128_GCM_SIV);
ALTER TABLE t_patch_type MODIFY COLUMN e Float64 CODEC(Default);
ALTER TABLE t_patch_type MODIFY COLUMN u Float64;
ALTER TABLE t_patch_type MODIFY COLUMN d Dynamic CODEC(FirstApplicable(Multiple(T64, LZ4, AES_128_GCM_SIV), ZSTD(3)));
ALTER TABLE t_patch_type MODIFY COLUMN p.x REMOVE CODEC;
ALTER TABLE t_patch_type MODIFY COLUMN p Tuple(z String, y String);
ALTER TABLE t_patch_type MODIFY COLUMN q Tuple(aa String, z String);
ALTER TABLE t_patch_type MODIFY COLUMN r Tuple(aa Dynamic, bb Dynamic);
ALTER TABLE t_patch_type MODIFY COLUMN p.z CODEC(AES_128_GCM_SIV), MODIFY COLUMN q.aa CODEC(ZSTD(1)),
    MODIFY COLUMN r.aa CODEC(FirstApplicable(Multiple(T64, LZ4, AES_128_GCM_SIV), ZSTD(3))),
    MODIFY COLUMN r.bb CODEC(FirstApplicable(Multiple(ALP, LZ4, AES_128_GCM_SIV), ZSTD(3)));

OPTIMIZE TABLE t_patch_type PARTITION ID 'patch-7de560d37452e9843336a587c92e1915-all' FINAL SETTINGS optimize_throw_if_noop = 1;

SELECT column, min(notEmpty(codec_block_counts) AND arrayAll(k -> position(k, 'AES') > 0, mapKeys(codec_block_counts))) AS encrypted
FROM mergeTreeCodecBlockCounts(currentDatabase(), t_patch_type)
WHERE startsWith(part_name, 'patch-') AND column IN ('v', 'w', 'e', 'u', 'd', 'p', 'r')
GROUP BY column ORDER BY column;

-- The whole column gets the codec of `q.z`, also the old `q.a`.
SELECT arraySort(groupUniqArrayArray(mapKeys(codec_block_counts)))
FROM mergeTreeCodecBlockCounts(currentDatabase(), t_patch_type)
WHERE startsWith(part_name, 'patch-') AND column = 'q';

SELECT count(), countIf(v >= 2000000), countIf(v >= 1000000 AND v < 2000000), sum(v), sum(w), sum(e), sum(u), sum(d.UInt64), countIf(p.y = 'Y'),
    countIf(q.z LIKE 'UPD2-%'), sum(r.aa.UInt64), sum(r.bb.Float64)
FROM t_patch_type SETTINGS apply_patch_parts = 1;

SELECT 'patch parts merged after a type change, encrypted by the default codec';

CREATE TABLE t_patch_default
(
    id UInt64,
    p Tuple(x UInt64, y UInt64),
    q Tuple(x String, y String),
    d Tuple(x String, y Dynamic),
    f Tuple(a String, b String) CODEC(FirstApplicable(Multiple(T64, LZ4), Default))
)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, default_compression_codec = 'LZ4, AES_128_GCM_SIV', enable_adaptive_codec_selection = 0,
         enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v2',
         max_bytes_to_merge_at_max_space_in_pool = 1;

INSERT INTO t_patch_default SELECT number, (1, number), ('A', 'SECRET-' || toString(number % 10)), ('A', number), (toString(number), 'SECRET-' || toString(number % 10)) FROM numbers(10000);
UPDATE t_patch_default SET p = (1, id + 1000000), q = ('A', 'UPD-' || toString(id % 10)), d = ('A', id + 1000000), f = (toString(id + 1000000), 'UPD-' || toString(id % 10)) WHERE id % 2 = 0;
UPDATE t_patch_default SET p = (1, id + 2000000), q = ('A', 'UPD2-' || toString(id % 10)), d = ('A', id + 2000000), f = (toString(id + 2000000), 'UPD2-' || toString(id % 10)) WHERE id % 3 = 0;

-- The patches keep `p.y`, `q.y` and `d.y`: now `p.bb` with `Default` in its codec, `q.bb` without a codec and `d.bb` whose
-- `FirstApplicable` encrypts the `UInt64` values. And `f.a` as `String`.
ALTER TABLE t_patch_default MODIFY COLUMN p Tuple(aa UInt64, bb UInt64);
ALTER TABLE t_patch_default MODIFY COLUMN q Tuple(aa String, bb String);
ALTER TABLE t_patch_default MODIFY COLUMN d Tuple(aa String, bb Dynamic);
ALTER TABLE t_patch_default MODIFY COLUMN f Tuple(a UInt64, b String);
ALTER TABLE t_patch_default MODIFY COLUMN p.aa CODEC(ZSTD(1)), MODIFY COLUMN p.bb CODEC(Delta, Default), MODIFY COLUMN q.aa CODEC(ZSTD(1)),
    MODIFY COLUMN d.aa CODEC(ZSTD(1)), MODIFY COLUMN d.bb CODEC(FirstApplicable(Multiple(T64, LZ4, AES_128_GCM_SIV), ZSTD(3)));

OPTIMIZE TABLE t_patch_default PARTITION ID 'patch-bf3f8023b9e59eeb684e813821037d34-all' FINAL SETTINGS optimize_throw_if_noop = 1;

SELECT column, min(notEmpty(codec_block_counts) AND arrayAll(k -> position(k, 'AES') > 0, mapKeys(codec_block_counts))) AS encrypted
FROM mergeTreeCodecBlockCounts(currentDatabase(), t_patch_default)
WHERE startsWith(part_name, 'patch-') AND (column IN ('p', 'q', 'f') OR (column = 'd' AND endsWith(substream, '.UInt64')))
GROUP BY column ORDER BY column;

SELECT count(), sum(p.bb), countIf(q.bb LIKE 'UPD-%'), sum(d.bb.UInt64), sum(f.a)
FROM t_patch_default SETTINGS apply_patch_parts = 1;

SELECT 'patch parts merged after a type change, nested Multiple';

CREATE TABLE t_patch_nested
(
    id UInt64,
    v UInt32 CODEC(FirstApplicable(Multiple(Multiple(T64, LZ4)), ZSTD(1))),
    n UInt32 CODEC(FirstApplicable(Multiple(Multiple(T64, LZ4), AES_128_GCM_SIV), ZSTD(1))),
    m UInt32
)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, enable_adaptive_codec_selection = 0,
         default_compression_codec = 'FirstApplicable(Multiple(Multiple(T64, LZ4)), ZSTD(1))',
         enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v2',
         max_bytes_to_merge_at_max_space_in_pool = 1;

INSERT INTO t_patch_nested SELECT number, number, number, number FROM numbers(10000);
UPDATE t_patch_nested SET v = id + 1000000, n = id + 1000000, m = id + 1000000 WHERE id % 2 = 0;
UPDATE t_patch_nested SET v = id + 2000000, n = id + 2000000, m = id + 2000000 WHERE id % 3 = 0;

ALTER TABLE t_patch_nested MODIFY COLUMN v UInt64 CODEC(FirstApplicable(Multiple(Multiple(T64, LZ4)), ZSTD(1)));
ALTER TABLE t_patch_nested MODIFY COLUMN n UInt64 CODEC(FirstApplicable(Multiple(Multiple(T64, LZ4), AES_128_GCM_SIV), ZSTD(1)));
ALTER TABLE t_patch_nested MODIFY COLUMN m UInt64;

OPTIMIZE TABLE t_patch_nested PARTITION ID 'patch-cd84e091992d987e34b58c4d5fd56c3c-all' FINAL SETTINGS optimize_throw_if_noop = 1;

SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 't_patch_nested' AND active AND startsWith(partition_id, 'patch-');

SELECT column, min(notEmpty(codec_block_counts) AND arrayAll(k -> position(k, 'AES') > 0, mapKeys(codec_block_counts))) AS encrypted
FROM mergeTreeCodecBlockCounts(currentDatabase(), t_patch_nested)
WHERE startsWith(part_name, 'patch-') AND column IN ('v', 'n', 'm')
GROUP BY column ORDER BY column;

SELECT count(), sum(v), sum(n), sum(m) FROM t_patch_nested SETTINGS apply_patch_parts = 1;

DROP TABLE t_patch_type SYNC;
DROP TABLE t_patch_default SYNC;
DROP TABLE t_patch_nested SYNC;
