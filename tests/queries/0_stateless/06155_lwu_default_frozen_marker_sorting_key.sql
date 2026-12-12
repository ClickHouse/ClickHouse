-- A sort-key column omitted from the part with a frozen default (a marker) keeps the value it had when the part was written,
-- so a lightweight `UPDATE` of a column its current `DEFAULT` reads must not postpone the patch of that column after the `DEFAULT` pass.
-- Otherwise `z DEFAULT intDiv(100, a)` is evaluated from `a = 0` and throws `ILLEGAL_DIVISION`.

SET enable_lightweight_update = 1;

DROP TABLE IF EXISTS t_lwu_frozen_marker;

CREATE TABLE t_lwu_frozen_marker (id UInt32, k UInt32) ENGINE = MergeTree ORDER BY (id, k)
SETTINGS skip_empty_columns_on_insert = 1,
         serialization_info_version = 'with_missing_columns',
         min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
         enable_block_number_column = 1, enable_block_offset_column = 1,
         apply_patches_on_merge = 0;

INSERT INTO t_lwu_frozen_marker VALUES (1, 0);
SYSTEM STOP MERGES t_lwu_frozen_marker;

ALTER TABLE t_lwu_frozen_marker ADD COLUMN a UInt32;
ALTER TABLE t_lwu_frozen_marker MODIFY COLUMN k UInt32 DEFAULT a + 100;
UPDATE t_lwu_frozen_marker SET a = 5 WHERE 1;
ALTER TABLE t_lwu_frozen_marker ADD COLUMN z UInt32 DEFAULT intDiv(100, a);

SELECT a, k, z FROM t_lwu_frozen_marker;
SELECT z FROM t_lwu_frozen_marker;
SELECT k, z FROM t_lwu_frozen_marker;

ALTER TABLE t_lwu_frozen_marker MODIFY SETTING apply_patches_on_merge = 1, enable_vertical_merge_algorithm = 0;
SYSTEM START MERGES t_lwu_frozen_marker;
OPTIMIZE TABLE t_lwu_frozen_marker FINAL;

SELECT a, k, z FROM t_lwu_frozen_marker;

DROP TABLE t_lwu_frozen_marker;
