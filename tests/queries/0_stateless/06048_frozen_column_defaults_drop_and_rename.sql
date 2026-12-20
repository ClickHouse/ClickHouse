-- A part does not store a column and records a default for it (`missing_columns` in `serialization.json`).
-- `ALTER` commands that drop or rename such a column and reuse a name in the same query:
-- the name of the dropped column is given to another column, or the column takes the name that another column leaves.
-- https://github.com/ClickHouse/ClickHouse/issues/137432
-- https://github.com/ClickHouse/ClickHouse/issues/137433

SET mutations_sync = 2, alter_sync = 2;

-- The first partition is a `Wide` part, the second one is a `Compact` part.

SELECT '-- The column with a frozen default is dropped, a stored column takes its name';
DROP TABLE IF EXISTS t_frozen_drop;
CREATE TABLE t_frozen_drop (id UInt64, x UInt32) ENGINE = MergeTree ORDER BY id PARTITION BY id % 2
SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0;
INSERT INTO t_frozen_drop VALUES (2, 42), (4, 44);
ALTER TABLE t_frozen_drop MODIFY SETTING min_rows_for_wide_part = 1000000, min_bytes_for_wide_part = '1G';
INSERT INTO t_frozen_drop VALUES (1, 41), (3, 43);
SELECT partition, part_type FROM system.parts WHERE database = currentDatabase() AND table = 't_frozen_drop' AND active ORDER BY partition;
ALTER TABLE t_frozen_drop ADD COLUMN m UInt32 DEFAULT 5;
ALTER TABLE t_frozen_drop MODIFY COLUMN m DEFAULT 6;
ALTER TABLE t_frozen_drop DROP COLUMN m, RENAME COLUMN x TO m;
SELECT * FROM t_frozen_drop ORDER BY id;
CHECK TABLE t_frozen_drop SETTINGS check_query_single_value_result = 1;
DETACH TABLE t_frozen_drop;
ATTACH TABLE t_frozen_drop;
SELECT 'detached parts', count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 't_frozen_drop';
SELECT * FROM t_frozen_drop ORDER BY id;
DROP TABLE t_frozen_drop;

SELECT '-- A stored column is renamed, the column with a frozen default takes its name';
DROP TABLE IF EXISTS t_frozen_rename;
CREATE TABLE t_frozen_rename (id UInt64, r UInt32) ENGINE = MergeTree ORDER BY id PARTITION BY id % 2
SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0;
INSERT INTO t_frozen_rename VALUES (2, 42), (4, 44);
ALTER TABLE t_frozen_rename MODIFY SETTING min_rows_for_wide_part = 1000000, min_bytes_for_wide_part = '1G';
INSERT INTO t_frozen_rename VALUES (1, 41), (3, 43);
ALTER TABLE t_frozen_rename ADD COLUMN m UInt32 DEFAULT 5;
ALTER TABLE t_frozen_rename MODIFY COLUMN m DEFAULT 6;
ALTER TABLE t_frozen_rename RENAME COLUMN r TO s, RENAME COLUMN m TO r;
INSERT INTO t_frozen_rename (id, s) VALUES (5, 45), (6, 46);
SELECT id, s, r FROM t_frozen_rename ORDER BY id;
CHECK TABLE t_frozen_rename SETTINGS check_query_single_value_result = 1;
SELECT 'unfinished mutations', count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_frozen_rename' AND NOT is_done;
DETACH TABLE t_frozen_rename;
ATTACH TABLE t_frozen_rename;
SELECT 'detached parts', count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 't_frozen_rename';
SELECT id, s, r FROM t_frozen_rename ORDER BY id;
OPTIMIZE TABLE t_frozen_rename FINAL;
SELECT id, s, r FROM t_frozen_rename ORDER BY id;
DROP TABLE t_frozen_rename;

SELECT '-- A stored column is dropped, the column with a frozen default takes its name';
DROP TABLE IF EXISTS t_frozen_drop_rename;
CREATE TABLE t_frozen_drop_rename (id UInt64, r UInt32) ENGINE = MergeTree ORDER BY id PARTITION BY id % 2
SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0;
INSERT INTO t_frozen_drop_rename VALUES (2, 42), (4, 44);
ALTER TABLE t_frozen_drop_rename MODIFY SETTING min_rows_for_wide_part = 1000000, min_bytes_for_wide_part = '1G';
INSERT INTO t_frozen_drop_rename VALUES (1, 41), (3, 43);
ALTER TABLE t_frozen_drop_rename ADD COLUMN m UInt32 DEFAULT 5;
ALTER TABLE t_frozen_drop_rename MODIFY COLUMN m DEFAULT 6;
ALTER TABLE t_frozen_drop_rename DROP COLUMN r, RENAME COLUMN m TO r;
INSERT INTO t_frozen_drop_rename (id) VALUES (5), (6);
SELECT * FROM t_frozen_drop_rename ORDER BY id;
CHECK TABLE t_frozen_drop_rename SETTINGS check_query_single_value_result = 1;
SELECT 'unfinished mutations', count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_frozen_drop_rename' AND NOT is_done;
DETACH TABLE t_frozen_drop_rename;
ATTACH TABLE t_frozen_drop_rename;
SELECT 'detached parts', count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 't_frozen_drop_rename';
SELECT * FROM t_frozen_drop_rename ORDER BY id;
OPTIMIZE TABLE t_frozen_drop_rename FINAL;
SELECT * FROM t_frozen_drop_rename ORDER BY id;
DROP TABLE t_frozen_drop_rename;

SELECT '-- The same, read before the mutation is executed';
DROP TABLE IF EXISTS t_frozen_pending;
CREATE TABLE t_frozen_pending (id UInt64, r UInt32) ENGINE = MergeTree ORDER BY id PARTITION BY id % 2
SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0;
INSERT INTO t_frozen_pending VALUES (2, 42), (4, 44);
ALTER TABLE t_frozen_pending MODIFY SETTING min_rows_for_wide_part = 1000000, min_bytes_for_wide_part = '1G';
INSERT INTO t_frozen_pending VALUES (1, 41), (3, 43);
ALTER TABLE t_frozen_pending ADD COLUMN m UInt32 DEFAULT 5;
ALTER TABLE t_frozen_pending MODIFY COLUMN m DEFAULT 6;
SYSTEM STOP MERGES t_frozen_pending;
ALTER TABLE t_frozen_pending DROP COLUMN r, RENAME COLUMN m TO r SETTINGS alter_sync = 0;
SELECT 'unfinished mutations', count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_frozen_pending' AND NOT is_done;
SELECT * FROM t_frozen_pending ORDER BY id;
SELECT id FROM t_frozen_pending WHERE r = 5 ORDER BY id;
SYSTEM START MERGES t_frozen_pending;
-- Waits for the mutations before it as well.
ALTER TABLE t_frozen_pending DELETE WHERE 0;
SELECT 'unfinished mutations', count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_frozen_pending' AND NOT is_done;
SELECT * FROM t_frozen_pending ORDER BY id;
DROP TABLE t_frozen_pending;

SELECT '-- The same, the parts are merged before or after the mutation is executed';
DROP TABLE IF EXISTS t_frozen_merge;
CREATE TABLE t_frozen_merge (id UInt64, r UInt32) ENGINE = MergeTree ORDER BY id
SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0;
INSERT INTO t_frozen_merge VALUES (1, 41);
INSERT INTO t_frozen_merge VALUES (2, 42);
ALTER TABLE t_frozen_merge ADD COLUMN m UInt32 DEFAULT 5;
ALTER TABLE t_frozen_merge MODIFY COLUMN m DEFAULT 6;
SYSTEM STOP MERGES t_frozen_merge;
ALTER TABLE t_frozen_merge DROP COLUMN r, RENAME COLUMN m TO r SETTINGS alter_sync = 0;
SYSTEM START MERGES t_frozen_merge;
-- A merge of the parts that the mutation has not processed applies the commands itself.
OPTIMIZE TABLE t_frozen_merge FINAL;
SELECT * FROM t_frozen_merge ORDER BY id;
-- Waits for the mutations before it as well.
ALTER TABLE t_frozen_merge DELETE WHERE 0;
SELECT * FROM t_frozen_merge ORDER BY id;
CHECK TABLE t_frozen_merge SETTINGS check_query_single_value_result = 1;
DROP TABLE t_frozen_merge;

SELECT '-- The column with a frozen default is renamed and dropped, a new column takes its first name';
DROP TABLE IF EXISTS t_frozen_rename_drop;
CREATE TABLE t_frozen_rename_drop (id UInt64, x UInt32) ENGINE = MergeTree ORDER BY id PARTITION BY id % 2
SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0;
INSERT INTO t_frozen_rename_drop VALUES (2, 42), (4, 44);
ALTER TABLE t_frozen_rename_drop MODIFY SETTING min_rows_for_wide_part = 1000000, min_bytes_for_wide_part = '1G';
INSERT INTO t_frozen_rename_drop VALUES (1, 41), (3, 43);
ALTER TABLE t_frozen_rename_drop ADD COLUMN m UInt32 DEFAULT 5;
ALTER TABLE t_frozen_rename_drop MODIFY COLUMN m DEFAULT 6;
SYSTEM STOP MERGES t_frozen_rename_drop;
ALTER TABLE t_frozen_rename_drop RENAME COLUMN m TO q, DROP COLUMN q, ADD COLUMN m UInt32 DEFAULT 9 SETTINGS alter_sync = 0;
SELECT * FROM t_frozen_rename_drop ORDER BY id;
SYSTEM START MERGES t_frozen_rename_drop;
-- Waits for the mutations before it as well.
ALTER TABLE t_frozen_rename_drop DELETE WHERE 0;
SELECT * FROM t_frozen_rename_drop ORDER BY id;
CHECK TABLE t_frozen_rename_drop SETTINGS check_query_single_value_result = 1;
DROP TABLE t_frozen_rename_drop;

SELECT '-- A drop of n drops the column n.a with a frozen default, n.a is added again before the mutation is executed';
-- https://github.com/ClickHouse/ClickHouse/issues/137686
DROP TABLE IF EXISTS t_frozen_nested_drop;
CREATE TABLE t_frozen_nested_drop (id UInt64) ENGINE = MergeTree ORDER BY id PARTITION BY id % 2
SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, share_nested_offsets = 1;
INSERT INTO t_frozen_nested_drop VALUES (2), (4);
ALTER TABLE t_frozen_nested_drop MODIFY SETTING min_rows_for_wide_part = 1000000, min_bytes_for_wide_part = '1G';
INSERT INTO t_frozen_nested_drop VALUES (1), (3);
ALTER TABLE t_frozen_nested_drop ADD COLUMN `n.a` String DEFAULT 'Hello';
ALTER TABLE t_frozen_nested_drop MODIFY COLUMN `n.a` DEFAULT 'World';
SYSTEM STOP MERGES t_frozen_nested_drop;
ALTER TABLE t_frozen_nested_drop DROP COLUMN n SETTINGS alter_sync = 0;
ALTER TABLE t_frozen_nested_drop ADD COLUMN `n.a` String DEFAULT 'New' SETTINGS alter_sync = 0;
SELECT id, `n.a` FROM t_frozen_nested_drop ORDER BY id;
SYSTEM START MERGES t_frozen_nested_drop;
-- Waits for the mutations before it as well.
ALTER TABLE t_frozen_nested_drop DELETE WHERE 0;
SELECT id, `n.a` FROM t_frozen_nested_drop ORDER BY id;
DROP TABLE t_frozen_nested_drop;

SELECT '-- The same commands over the columns that an insert has omitted';
DROP TABLE IF EXISTS t_omitted_drop_rename;
CREATE TABLE t_omitted_drop_rename (id UInt64, a UInt32, b UInt32, c UInt32, x UInt32, y UInt32, z UInt32)
ENGINE = MergeTree ORDER BY id PARTITION BY id % 2
SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0,
    skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns';
INSERT INTO t_omitted_drop_rename VALUES (2, 0, 0, 0, 12, 22, 32), (4, 0, 0, 0, 14, 24, 34);
ALTER TABLE t_omitted_drop_rename MODIFY SETTING min_rows_for_wide_part = 1000000, min_bytes_for_wide_part = '1G';
INSERT INTO t_omitted_drop_rename VALUES (1, 0, 0, 0, 11, 21, 31), (3, 0, 0, 0, 13, 23, 33);
ALTER TABLE t_omitted_drop_rename DROP COLUMN a, RENAME COLUMN x TO a;
ALTER TABLE t_omitted_drop_rename RENAME COLUMN y TO y2, RENAME COLUMN b TO y;
ALTER TABLE t_omitted_drop_rename DROP COLUMN z, RENAME COLUMN c TO z;
SELECT id, a, y2, y, z FROM t_omitted_drop_rename ORDER BY id;
CHECK TABLE t_omitted_drop_rename SETTINGS check_query_single_value_result = 1;
SELECT 'unfinished mutations', count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_omitted_drop_rename' AND NOT is_done;
DETACH TABLE t_omitted_drop_rename;
ATTACH TABLE t_omitted_drop_rename;
SELECT 'detached parts', count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 't_omitted_drop_rename';
SELECT id, a, y2, y, z FROM t_omitted_drop_rename ORDER BY id;
DROP TABLE t_omitted_drop_rename;
