-- Parts that store different sets of the `_block_number` / `_block_offset` columns are not merged together.
-- A part that stores neither of them is merged with the parts that store both.

SET mutations_sync = 2;
SET alter_sync = 2;

DROP TABLE IF EXISTS t_merge_block_columns;
DROP TABLE IF EXISTS t_merge_block_columns_src;

CREATE TABLE t_merge_block_columns (id UInt64, v UInt64) ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

INSERT INTO t_merge_block_columns VALUES (1, 1);
INSERT INTO t_merge_block_columns VALUES (2, 2);

OPTIMIZE TABLE t_merge_block_columns FINAL SETTINGS optimize_throw_if_noop = 1;

-- A merged part stores both columns, and a new part stores none.
INSERT INTO t_merge_block_columns VALUES (3, 3);

OPTIMIZE TABLE t_merge_block_columns FINAL SETTINGS optimize_throw_if_noop = 1;

SELECT 'merged with a new part', count() FROM system.parts
WHERE database = currentDatabase() AND table = 't_merge_block_columns' AND active;

-- A part of a table with only `enable_block_offset_column` stores `_block_offset` without `_block_number`.
CREATE TABLE t_merge_block_columns_src (id UInt64, v UInt64) ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 0, enable_block_offset_column = 1;

INSERT INTO t_merge_block_columns_src VALUES (6, 6);
INSERT INTO t_merge_block_columns_src VALUES (7, 7);

OPTIMIZE TABLE t_merge_block_columns_src FINAL SETTINGS optimize_throw_if_noop = 1;

ALTER TABLE t_merge_block_columns ATTACH PARTITION tuple() FROM t_merge_block_columns_src;

OPTIMIZE TABLE t_merge_block_columns FINAL SETTINGS optimize_throw_if_noop = 1; -- { serverError CANNOT_ASSIGN_OPTIMIZE }

SELECT 'different block columns', count() FROM system.parts
WHERE database = currentDatabase() AND table = 't_merge_block_columns' AND active;

-- A mutation stores the enabled columns in every part, so the parts are merged again.
ALTER TABLE t_merge_block_columns UPDATE v = v + 1 WHERE 1;

OPTIMIZE TABLE t_merge_block_columns FINAL SETTINGS optimize_throw_if_noop = 1;

SELECT 'after mutation', count() FROM system.parts
WHERE database = currentDatabase() AND table = 't_merge_block_columns' AND active;

SELECT id, v FROM t_merge_block_columns ORDER BY id;

DROP TABLE t_merge_block_columns;
DROP TABLE t_merge_block_columns_src;

-- In a table with only one of the columns enabled, a merged part stores that column, and a new part stores none
-- and counts as having both. So a new part is merged only with other new parts.
DROP TABLE IF EXISTS t_merge_block_columns_single;

CREATE TABLE t_merge_block_columns_single (id UInt64) ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 0;

INSERT INTO t_merge_block_columns_single VALUES (1);
INSERT INTO t_merge_block_columns_single VALUES (2);

OPTIMIZE TABLE t_merge_block_columns_single FINAL SETTINGS optimize_throw_if_noop = 1;

INSERT INTO t_merge_block_columns_single VALUES (3);

OPTIMIZE TABLE t_merge_block_columns_single FINAL SETTINGS optimize_throw_if_noop = 1; -- { serverError CANNOT_ASSIGN_OPTIMIZE }

SELECT 'only one column enabled', count() FROM system.parts
WHERE database = currentDatabase() AND table = 't_merge_block_columns_single' AND active;

DROP TABLE t_merge_block_columns_single;
