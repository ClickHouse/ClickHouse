-- Disable force_primary_key_reverse_order: tests _part_offset virtual column, values depend on key direction
SET force_primary_key_reverse_order = 0;

SET allow_reserved_column_names = 1;
CREATE TABLE test_table
(
    `key` UInt32,
    `_part_offset` DEFAULT 0
)
ENGINE = MergeTree
ORDER BY key;

INSERT INTO test_table (key) SELECT number
FROM numbers(10);

SELECT *
FROM test_table
ORDER BY key;

SELECT
    key,
    _part_offset
FROM test_table
ORDER BY key;

-- A column added by ALTER gets its default in the parts written before it, also after a merge.
CREATE TABLE t_added (k UInt32) ENGINE = MergeTree ORDER BY k SETTINGS min_bytes_for_wide_part = 0;
INSERT INTO t_added VALUES (1), (2), (3);
ALTER TABLE t_added ADD COLUMN _part_offset UInt64 DEFAULT 42;
INSERT INTO t_added VALUES (4, 100), (5, 200);
SELECT k, _part_offset FROM t_added ORDER BY k;
SELECT count() FROM t_added WHERE _part_offset = 42;
OPTIMIZE TABLE t_added FINAL;
ALTER TABLE t_added RENAME COLUMN _part_offset TO p;
SELECT k, p FROM t_added ORDER BY k;

-- The column keeps its own type.
CREATE TABLE t_added_types (k UInt32) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_added_types VALUES (1), (2);
ALTER TABLE t_added_types ADD COLUMN _part_offset Nullable(UInt64);
SELECT k, _part_offset FROM t_added_types ORDER BY k;
ALTER TABLE t_added_types DROP COLUMN _part_offset;
ALTER TABLE t_added_types ADD COLUMN _part_offset String;
SELECT k, _part_offset, length(_part_offset) FROM t_added_types ORDER BY k;
ALTER TABLE t_added_types ADD COLUMN _part_granule_offset UInt32 DEFAULT 7;
ALTER TABLE t_added_types ADD COLUMN _distance Nullable(Float64);
SELECT k, _part_granule_offset, _distance FROM t_added_types ORDER BY k;

-- A patch_parts_version = 'v1' patch written before the column was added is still applied, read and merged.
SET enable_lightweight_update = 1, apply_patch_parts = 1;
CREATE TABLE t_added_patch (k UInt32, x UInt32) ENGINE = MergeTree ORDER BY k
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v1', apply_patches_on_merge = 1;
SYSTEM STOP MERGES t_added_patch;
INSERT INTO t_added_patch VALUES (1, 100), (2, 200), (3, 300);
UPDATE t_added_patch SET x = 999 WHERE k = 2;
ALTER TABLE t_added_patch ADD COLUMN _part_offset UInt64 DEFAULT 42;
SELECT k, x, _part_offset FROM t_added_patch ORDER BY k;
SELECT k, x FROM t_added_patch WHERE k >= 2 ORDER BY k;
SYSTEM START MERGES t_added_patch;
OPTIMIZE TABLE t_added_patch FINAL;
SELECT k, x, _part_offset FROM t_added_patch ORDER BY k SETTINGS apply_patch_parts = 0;

-- Lazy FINAL does not read the rows again by the values of such a column.
CREATE TABLE t_added_final (k Nullable(UInt64), a UInt32) ENGINE = ReplacingMergeTree ORDER BY k
SETTINGS allow_nullable_key = 1, index_granularity = 3;
SYSTEM STOP MERGES t_added_final;
INSERT INTO t_added_final SELECT number, number FROM numbers(100);
ALTER TABLE t_added_final ADD COLUMN _part_offset UInt64 DEFAULT 0;
INSERT INTO t_added_final (k, a) SELECT number, number + 1000 FROM numbers(50, 50);
SELECT groupArray(a) FROM (SELECT a FROM t_added_final FINAL WHERE a IN (7, 60, 1060) ORDER BY a)
SETTINGS query_plan_optimize_lazy_final = 1, min_filtered_ratio_for_lazy_final = 0;

-- Applying such a patch does not evaluate the column's default when the query does not read the column.
CREATE TABLE t_added_patch_default (k UInt32, x UInt32, z UInt64) ENGINE = MergeTree ORDER BY k
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v1';
SYSTEM STOP MERGES t_added_patch_default;
INSERT INTO t_added_patch_default VALUES (1, 100, 10), (2, 200, 20), (3, 300, 25);
UPDATE t_added_patch_default SET x = 999 WHERE k = 2;
ALTER TABLE t_added_patch_default ADD COLUMN _part_offset UInt64 DEFAULT intDiv(100, z);
SELECT k, x FROM t_added_patch_default ORDER BY k;
SELECT k, x, _part_offset FROM t_added_patch_default PREWHERE k >= 2 ORDER BY k;
