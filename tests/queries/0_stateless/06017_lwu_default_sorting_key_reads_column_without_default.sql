-- The sort-key column `k` is not stored in the part, and its `DEFAULT` reads `a`, which is not stored either and has no
-- `DEFAULT` of its own. A lightweight `UPDATE` of `a` must not change `k`: the rows of the part are sorted by the value its
-- `DEFAULT` gave, so ordered reads must keep returning the rows in the order of the key.

SET allow_experimental_lightweight_update = 1;
-- Disable force_primary_key_reverse_order: `ALTER TABLE ... MODIFY ORDER BY` cannot express `DESC`, so it would change the direction of a forced descending key
SET force_primary_key_reverse_order = 0;

DROP TABLE IF EXISTS t_lwu_key_reads_no_default;

CREATE TABLE t_lwu_key_reads_no_default (id UInt32, suffix UInt32) ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, apply_patches_on_merge = 0, patch_parts_version = 'v1';

INSERT INTO t_lwu_key_reads_no_default VALUES (0, 0), (0, 1);
SYSTEM STOP MERGES t_lwu_key_reads_no_default;

ALTER TABLE t_lwu_key_reads_no_default ADD COLUMN a UInt32;
ALTER TABLE t_lwu_key_reads_no_default ADD COLUMN k UInt32, MODIFY ORDER BY (id, k);
ALTER TABLE t_lwu_key_reads_no_default MODIFY COLUMN k UInt32 DEFAULT a + 100;

UPDATE t_lwu_key_reads_no_default SET a = 10 WHERE suffix = 0;

SELECT suffix, k FROM t_lwu_key_reads_no_default ORDER BY id, k, suffix SETTINGS optimize_read_in_order = 1;
SELECT suffix, k FROM t_lwu_key_reads_no_default ORDER BY id, k, suffix SETTINGS optimize_read_in_order = 0;
SELECT k FROM t_lwu_key_reads_no_default ORDER BY id, k LIMIT 1 SETTINGS optimize_read_in_order = 1;

DROP TABLE t_lwu_key_reads_no_default;
