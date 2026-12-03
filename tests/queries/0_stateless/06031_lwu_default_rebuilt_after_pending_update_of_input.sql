-- A column the part does not store has a `DEFAULT` that reads a column a pending on-fly mutation or a lightweight update
-- newer than it changes. Read with `apply_mutations_on_fly = 1`, it must agree with the changed column, as it does once the
-- mutations are materialized.
-- The tables have no sparse columns: `groupArray` does not keep the order of the rows of a sparse column,
-- https://github.com/ClickHouse/ClickHouse/issues/123817.

SET enable_lightweight_update = 1;

-- A pending `UPDATE` of the input, no patch; the query reads the `DEFAULT` columns only after the mutation.
DROP TABLE IF EXISTS t_update_input;
CREATE TABLE t_update_input (id UInt64, a UInt64) ENGINE = MergeTree ORDER BY id SETTINGS ratio_of_defaults_for_sparse_serialization = 1;
INSERT INTO t_update_input SELECT number, number FROM numbers(10);
ALTER TABLE t_update_input ADD COLUMN d UInt64 DEFAULT a * 10;
ALTER TABLE t_update_input ADD COLUMN e UInt64 DEFAULT d + 1;
SYSTEM STOP MERGES t_update_input;
ALTER TABLE t_update_input UPDATE a = a + 100 WHERE id < 5 SETTINGS mutations_sync = 0, alter_sync = 0;
SELECT 't_update_input', 'on fly', groupArray(a), groupArray(d), groupArray(e) FROM (SELECT a, d, e FROM t_update_input ORDER BY id SETTINGS apply_mutations_on_fly = 1);
SYSTEM START MERGES t_update_input;
ALTER TABLE t_update_input DELETE WHERE id = 999 SETTINGS mutations_sync = 2;
SELECT 't_update_input', 'materialized', groupArray(a), groupArray(d), groupArray(e) FROM (SELECT a, d, e FROM t_update_input ORDER BY id);
DROP TABLE t_update_input;

-- The mutation reads the `DEFAULT` column it changes the input of: the condition sees the value from the old input.
DROP TABLE IF EXISTS t_update_reads_default;
CREATE TABLE t_update_reads_default (id UInt64, a UInt64) ENGINE = MergeTree ORDER BY id SETTINGS ratio_of_defaults_for_sparse_serialization = 1;
INSERT INTO t_update_reads_default SELECT number, number FROM numbers(10);
ALTER TABLE t_update_reads_default ADD COLUMN d UInt64 DEFAULT a * 10;
ALTER TABLE t_update_reads_default ADD COLUMN e UInt64 DEFAULT d + 1;
SYSTEM STOP MERGES t_update_reads_default;
ALTER TABLE t_update_reads_default UPDATE a = a + 100 WHERE d >= 50 SETTINGS mutations_sync = 0, alter_sync = 0;
SELECT 't_update_reads_default', 'on fly', groupArray(a), groupArray(d), groupArray(e) FROM (SELECT a, d, e FROM t_update_reads_default ORDER BY id SETTINGS apply_mutations_on_fly = 1);
SYSTEM START MERGES t_update_reads_default;
ALTER TABLE t_update_reads_default DELETE WHERE id = 999 SETTINGS mutations_sync = 2;
SELECT 't_update_reads_default', 'materialized', groupArray(a), groupArray(d), groupArray(e) FROM (SELECT a, d, e FROM t_update_reads_default ORDER BY id);
DROP TABLE t_update_reads_default;

-- A pending `DELETE` reads the `DEFAULT` column, and a lightweight update newer than it changes the input: `d` agrees
-- with the updated `a`, as when the `DELETE` does not read it. The result after materialization is not checked: the
-- `DELETE` rewrites all the columns and stores `d` computed from `a` before the update, unless the mutation issued to wait
-- for it is squashed together with it into one with a version above the patch.
DROP TABLE IF EXISTS t_delete_then_patch_v1;
CREATE TABLE t_delete_then_patch_v1 (id UInt64, a UInt64) ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v1',
    ratio_of_defaults_for_sparse_serialization = 1;
INSERT INTO t_delete_then_patch_v1 SELECT number, number FROM numbers(10);
ALTER TABLE t_delete_then_patch_v1 ADD COLUMN d UInt64 DEFAULT a * 10;
SYSTEM STOP MERGES t_delete_then_patch_v1;
ALTER TABLE t_delete_then_patch_v1 DELETE WHERE d = 90 SETTINGS mutations_sync = 0, alter_sync = 0;
UPDATE t_delete_then_patch_v1 SET a = a + 100 WHERE id < 5;
SELECT 't_delete_then_patch_v1', 'on fly', groupArray(a), groupArray(d) FROM (SELECT a, d FROM t_delete_then_patch_v1 ORDER BY id SETTINGS apply_mutations_on_fly = 1);
SELECT 't_delete_then_patch_v1', 'on fly, only the DEFAULT column', groupArray(d) FROM (SELECT d FROM t_delete_then_patch_v1 ORDER BY id SETTINGS apply_mutations_on_fly = 1);
DROP TABLE t_delete_then_patch_v1;

DROP TABLE IF EXISTS t_delete_then_patch_v2;
CREATE TABLE t_delete_then_patch_v2 (id UInt64, a UInt64) ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v2',
    ratio_of_defaults_for_sparse_serialization = 1;
INSERT INTO t_delete_then_patch_v2 SELECT number, number FROM numbers(10);
ALTER TABLE t_delete_then_patch_v2 ADD COLUMN d UInt64 DEFAULT a * 10;
SYSTEM STOP MERGES t_delete_then_patch_v2;
ALTER TABLE t_delete_then_patch_v2 DELETE WHERE d = 90 SETTINGS mutations_sync = 0, alter_sync = 0;
UPDATE t_delete_then_patch_v2 SET a = a + 100 WHERE id < 5;
SELECT 't_delete_then_patch_v2', 'on fly', groupArray(a), groupArray(d) FROM (SELECT a, d FROM t_delete_then_patch_v2 ORDER BY id SETTINGS apply_mutations_on_fly = 1);
SELECT 't_delete_then_patch_v2', 'on fly, only the DEFAULT column', groupArray(d) FROM (SELECT d FROM t_delete_then_patch_v2 ORDER BY id SETTINGS apply_mutations_on_fly = 1);
DROP TABLE t_delete_then_patch_v2;
