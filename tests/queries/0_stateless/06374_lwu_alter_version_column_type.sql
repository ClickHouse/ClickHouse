-- ALTER MODIFY COLUMN may widen the version column of VersionedCollapsingMergeTree, which is a
-- sort-key column. Until the rewriting mutation materializes, v2 patch parts and main parts hold
-- that column in different types: patches written before the ALTER keep the old type, patches
-- written after it carry the new type, while old main parts still store the old one.

SET enable_lightweight_update = 1;
SET apply_patch_parts = 1;
SET mutations_sync = 0;
SET alter_sync = 0;

DROP TABLE IF EXISTS t_lwu_ver_type SYNC;

-- Wide parts, UInt8 -> UInt32.
CREATE TABLE t_lwu_ver_type (id UInt64, k UInt64, v UInt64, sign Int8, ver UInt8)
ENGINE = VersionedCollapsingMergeTree(sign, ver) ORDER BY k
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1,
         patch_parts_version = 'v2', apply_patches_on_merge = 1, min_bytes_for_wide_part = 0;

-- Two versions of every key.
INSERT INTO t_lwu_ver_type SELECT number, number % 500, 0, 1, intDiv(number, 500) + 1 FROM numbers(1000);

-- Keep the rewriting mutation of the ALTER pending.
SYSTEM STOP MERGES t_lwu_ver_type;

-- Patch written while the version column is UInt8.
UPDATE t_lwu_ver_type SET v = 1 WHERE id % 10 = 0;

ALTER TABLE t_lwu_ver_type MODIFY COLUMN ver UInt32;

-- Patch with the old version type over a main part with the old version type.
SELECT count(), sum(v), countIf(v = 1) FROM t_lwu_ver_type;

-- A main part in the new type, with versions that do not fit into UInt8.
INSERT INTO t_lwu_ver_type SELECT number + 1000, number, 0, 1, 300 FROM numbers(500);

-- Patch written after the ALTER carries the version column as UInt32 and covers both main parts.
UPDATE t_lwu_ver_type SET v = 2 WHERE id % 20 = 0;

-- Patches of both version types over main parts of both version types.
SELECT count(), sum(v), countIf(v = 2), countIf(v = 1) FROM t_lwu_ver_type;
SELECT ver, count(), sum(v) FROM t_lwu_ver_type GROUP BY ver ORDER BY ver;

SYSTEM START MERGES t_lwu_ver_type;

-- Barrier: mutations run in order, so waiting for this one waits for the ALTER as well.
ALTER TABLE t_lwu_ver_type UPDATE v = v WHERE 0 SETTINGS mutations_sync = 2;

-- Patch with the old version type over main parts rewritten to the new version type.
SELECT count(), sum(v), countIf(v = 2), countIf(v = 1) FROM t_lwu_ver_type;

-- Materialize the patches (the barrier mutation or this merge applies them).
OPTIMIZE TABLE t_lwu_ver_type FINAL;
SELECT count(), sum(v), countIf(v = 2), countIf(v = 1) FROM t_lwu_ver_type SETTINGS apply_patch_parts = 0;

DROP TABLE t_lwu_ver_type SYNC;

-- Compact parts, patch written after the ALTER.
CREATE TABLE t_lwu_ver_type (id UInt64, k UInt64, v UInt64, sign Int8, ver UInt8)
ENGINE = VersionedCollapsingMergeTree(sign, ver) ORDER BY k
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1,
         patch_parts_version = 'v2', min_bytes_for_wide_part = '10G', min_rows_for_wide_part = 1000000000;

INSERT INTO t_lwu_ver_type SELECT number, number % 500, 0, 1, intDiv(number, 500) + 1 FROM numbers(1000);

SYSTEM STOP MERGES t_lwu_ver_type;

ALTER TABLE t_lwu_ver_type MODIFY COLUMN ver UInt32;

UPDATE t_lwu_ver_type SET v = 2 WHERE id % 20 = 0;

SELECT count(), sum(v), countIf(v = 2) FROM t_lwu_ver_type;
SELECT DISTINCT part_type FROM system.parts WHERE database = currentDatabase() AND table = 't_lwu_ver_type' AND active AND NOT startsWith(name, 'patch');

DROP TABLE t_lwu_ver_type SYNC;

-- The version column is in the PRIMARY KEY: patch granules are selected by comparing the primary index of
-- the main part (still UInt8) with the one of the patch (UInt32). The settings of the primary key cache are
-- pinned to keep the index written by INSERT in memory.
CREATE TABLE t_lwu_ver_type (k UInt64, v UInt64, sign Int8, ver UInt8)
ENGINE = VersionedCollapsingMergeTree(sign, ver) ORDER BY (k, ver)
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1,
         patch_parts_version = 'v2', min_bytes_for_wide_part = 0, index_granularity = 8,
         use_primary_key_cache = 0, prewarm_primary_key_cache = 0;

SYSTEM STOP MERGES t_lwu_ver_type;

-- Every key takes 25 granules, otherwise the index in memory does not keep the version column.
INSERT INTO t_lwu_ver_type SELECT intDiv(number, 200), number, 1, number % 200 + 1 FROM numbers(10000);

ALTER TABLE t_lwu_ver_type MODIFY COLUMN ver UInt32;

UPDATE t_lwu_ver_type SET v = 0 WHERE v % 10 = 0;

SELECT count(), sum(v) FROM t_lwu_ver_type;
SELECT count(), sum(v) FROM t_lwu_ver_type WHERE k >= 25;

DROP TABLE t_lwu_ver_type SYNC;

-- The same, but the version column is the first one of the PRIMARY KEY.
CREATE TABLE t_lwu_ver_type (k UInt64, v UInt64, sign Int8, ver UInt8)
ENGINE = VersionedCollapsingMergeTree(sign, ver) ORDER BY (ver, k)
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1,
         patch_parts_version = 'v2', min_bytes_for_wide_part = 0, index_granularity = 8,
         use_primary_key_cache = 0, prewarm_primary_key_cache = 0;

SYSTEM STOP MERGES t_lwu_ver_type;

INSERT INTO t_lwu_ver_type SELECT number, number, 1, intDiv(number, 200) + 1 FROM numbers(10000);

ALTER TABLE t_lwu_ver_type MODIFY COLUMN ver UInt32;

UPDATE t_lwu_ver_type SET v = 0 WHERE v % 10 = 0;

SELECT count(), sum(v) FROM t_lwu_ver_type;

DROP TABLE t_lwu_ver_type SYNC;
