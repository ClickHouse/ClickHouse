-- A command of an ALTER is prepared against the columns as the previous commands of the statement leave them.
-- https://github.com/ClickHouse/ClickHouse/issues/127444

DROP TABLE IF EXISTS t_alter_previous_commands;
CREATE TABLE t_alter_previous_commands (id UInt64, p Tuple(a UInt8, b UInt8), arr Array(UInt8)) ENGINE = MergeTree ORDER BY id;

-- A column added by the statement is the target of a later MODIFY, not the subcolumn with the same name.
ALTER TABLE t_alter_previous_commands ADD COLUMN `p.b` Map(String, UInt8), MODIFY COLUMN `p.b` Map(String, UInt16);
ALTER TABLE t_alter_previous_commands ADD COLUMN `arr.size0` UInt64, MODIFY COLUMN `arr.size0` UInt32 COMMENT 'c';
SELECT name, type, comment FROM system.columns WHERE database = currentDatabase() AND table = 't_alter_previous_commands' AND name IN ('p.b', 'arr.size0') ORDER BY position;

-- The same for a codec: it goes to the added column, not to the element of the tuple that the statement drops.
ALTER TABLE t_alter_previous_commands ADD COLUMN `p.a` UInt64, MODIFY COLUMN `p.a` CODEC(LZ4), DROP COLUMN p;
SELECT name, type, compression_codec FROM system.columns WHERE database = currentDatabase() AND table = 't_alter_previous_commands' AND name = 'p.a';

-- IF EXISTS and IF NOT EXISTS see the columns added and dropped by the previous commands.
ALTER TABLE t_alter_previous_commands ADD COLUMN q UInt8, MODIFY COLUMN IF EXISTS q UInt16 COMMENT 'modified';
SELECT name, type, comment FROM system.columns WHERE database = currentDatabase() AND table = 't_alter_previous_commands' AND name = 'q';
ALTER TABLE t_alter_previous_commands DROP COLUMN q, ADD COLUMN IF NOT EXISTS q String;
SELECT name, type, comment FROM system.columns WHERE database = currentDatabase() AND table = 't_alter_previous_commands' AND name = 'q';

-- ADD ENUM VALUES extends the type of the column added by the previous command.
ALTER TABLE t_alter_previous_commands ADD COLUMN e Enum8('a' = 1), MODIFY COLUMN e ADD ENUM VALUES('b' = 2);
SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 't_alter_previous_commands' AND name = 'e';

-- IF NOT EXISTS sees that the previous command renamed the column away.
ALTER TABLE t_alter_previous_commands RENAME COLUMN q TO r, ADD COLUMN IF NOT EXISTS q Int32;
SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 't_alter_previous_commands' AND name IN ('q', 'r') ORDER BY position;

SHOW CREATE TABLE t_alter_previous_commands;
DROP TABLE t_alter_previous_commands;

-- A column added by the statement keeps its ALIAS kind for the later commands: an ALIAS has no subcolumns to modify.
CREATE TABLE t_alter_previous_commands_alias (id UInt64) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_alter_previous_commands_alias ADD COLUMN p Tuple(a UInt32) ALIAS tuple(toUInt32(id)), MODIFY COLUMN IF EXISTS `p.a` CODEC(LZ4) SETTINGS enable_subcolumn_codecs = 0;
SELECT name, type, default_kind, compression_codec FROM system.columns WHERE database = currentDatabase() AND table = 't_alter_previous_commands_alias' ORDER BY position;
SELECT position(create_table_query, 'CODEC') FROM system.tables WHERE database = currentDatabase() AND name = 't_alter_previous_commands_alias';
DROP TABLE t_alter_previous_commands_alias;

-- A column that the statement turns from an ALIAS into a stored column has subcolumns for the later commands, which are validated.
CREATE TABLE t_alter_previous_commands_alias (id UInt64, p Tuple(a UInt32) ALIAS tuple(toUInt32(id))) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_alter_previous_commands_alias MODIFY COLUMN p DEFAULT tuple(toUInt32(id)), MODIFY COLUMN IF EXISTS `p.a` CODEC(LZ4) SETTINGS enable_subcolumn_codecs = 0; -- { serverError SUPPORT_IS_DISABLED }
DROP TABLE t_alter_previous_commands_alias;

-- The placement of a column (FIRST / AFTER) decides which columns DROP COLUMN of a Nested group removes: `n.b` placed
-- after `n.a` is dropped together with `n`, so the following DROP COLUMN `n.b` finds no such column.
CREATE TABLE t_alter_previous_commands_nested (`n.a` Array(UInt32), id UInt64) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_alter_previous_commands_nested ADD COLUMN `n.b` Array(UInt32) AFTER `n.a`, DROP COLUMN n, DROP COLUMN `n.b`; -- { serverError NOT_FOUND_COLUMN_IN_BLOCK }
DROP TABLE t_alter_previous_commands_nested;

CREATE TABLE t_alter_previous_commands_nested (`n.a` Array(UInt32), id UInt64, `n.b` Array(UInt32)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_alter_previous_commands_nested MODIFY COLUMN `n.b` Array(UInt32) AFTER `n.a`, DROP COLUMN n, DROP COLUMN `n.b`; -- { serverError NOT_FOUND_COLUMN_IN_BLOCK }
DROP TABLE t_alter_previous_commands_nested;

-- DROP COLUMN IF EXISTS of a Nested group drops the group like DROP COLUMN does, so the metadata agrees with the mutation
-- and the data of the group is not lost while its columns stay.
CREATE TABLE t_alter_previous_commands_nested (id UInt64, `n.a` Array(UInt32)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_alter_previous_commands_nested VALUES (1, [42]);
ALTER TABLE t_alter_previous_commands_nested DROP COLUMN IF EXISTS n;
SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 't_alter_previous_commands_nested' ORDER BY position;
SELECT * FROM t_alter_previous_commands_nested;
DROP TABLE t_alter_previous_commands_nested;

CREATE TABLE t_alter_previous_commands_nested (id UInt64, `n.a` Array(UInt32)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_alter_previous_commands_nested VALUES (1, [42]);
ALTER TABLE t_alter_previous_commands_nested DROP COLUMN IF EXISTS n, DROP COLUMN IF EXISTS `n.a`;
SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 't_alter_previous_commands_nested' ORDER BY position;
SELECT * FROM t_alter_previous_commands_nested;
DROP TABLE t_alter_previous_commands_nested;

-- The mutation of DROP COLUMN of a Nested group drops each column of the group, so a column of the group created again
-- by the same ALTER starts empty in a wide part instead of keeping the data of the dropped column.
CREATE TABLE t_alter_previous_commands_nested (id UInt64, n Nested(a UInt32, b UInt32)) ENGINE = MergeTree ORDER BY id SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0;
INSERT INTO t_alter_previous_commands_nested VALUES (1, [11], [42]);
ALTER TABLE t_alter_previous_commands_nested DROP COLUMN n, ADD COLUMN IF NOT EXISTS `n.b` Array(UInt64);
SELECT id, `n.b` FROM t_alter_previous_commands_nested;
SELECT column, type FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_alter_previous_commands_nested' AND active ORDER BY column;
DROP TABLE t_alter_previous_commands_nested;

CREATE TABLE t_alter_previous_commands_nested (id UInt64, n Nested(a UInt32, b UInt32)) ENGINE = MergeTree ORDER BY id SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0;
INSERT INTO t_alter_previous_commands_nested VALUES (1, [11], [42]);
ALTER TABLE t_alter_previous_commands_nested DROP COLUMN n, ADD COLUMN n Nested(b UInt64);
SELECT id, `n.b` FROM t_alter_previous_commands_nested;
DROP TABLE t_alter_previous_commands_nested;

CREATE TABLE t_alter_previous_commands_nested (n Nested(a UInt32), id UInt64) ENGINE = MergeTree ORDER BY id SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0;
INSERT INTO t_alter_previous_commands_nested VALUES ([42], 1);
ALTER TABLE t_alter_previous_commands_nested ADD COLUMN `n.b` Array(UInt32), DROP COLUMN n, RENAME COLUMN IF EXISTS `n.b` TO `n.a`;
SELECT id, `n.a` FROM t_alter_previous_commands_nested;
DROP TABLE t_alter_previous_commands_nested;

-- A column dropped and added again by the same ALTER can be renamed in it: the mutation removes the data of the dropped
-- column instead of renaming it.
CREATE TABLE t_alter_previous_commands_readd (id UInt64, q UInt32) ENGINE = MergeTree ORDER BY id SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_alter_previous_commands_readd VALUES (1, 42);
ALTER TABLE t_alter_previous_commands_readd DROP COLUMN q, ADD COLUMN IF NOT EXISTS q UInt32 DEFAULT 7, RENAME COLUMN IF EXISTS q TO r;
SELECT id, r FROM t_alter_previous_commands_readd;
DROP TABLE t_alter_previous_commands_readd;

-- The same when the part stores only the mark that the values of the column are defaults.
CREATE TABLE t_alter_previous_commands_readd (id UInt64, q UInt32) ENGINE = MergeTree ORDER BY id SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns';
INSERT INTO t_alter_previous_commands_readd VALUES (1, 0);
ALTER TABLE t_alter_previous_commands_readd DROP COLUMN q, ADD COLUMN IF NOT EXISTS q UInt32 DEFAULT 7, RENAME COLUMN IF EXISTS q TO r;
SELECT id, r FROM t_alter_previous_commands_readd;
DROP TABLE t_alter_previous_commands_readd;

-- And when that column is renamed before it is dropped, in a wide and in a compact part.
CREATE TABLE t_alter_previous_commands_readd (id UInt64, q UInt32) ENGINE = MergeTree ORDER BY id SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns';
INSERT INTO t_alter_previous_commands_readd VALUES (1, 0);
ALTER TABLE t_alter_previous_commands_readd RENAME COLUMN q TO r, DROP COLUMN r, ADD COLUMN IF NOT EXISTS q UInt32 DEFAULT 7;
SELECT id, q FROM t_alter_previous_commands_readd;
DROP TABLE t_alter_previous_commands_readd;

CREATE TABLE t_alter_previous_commands_readd (id UInt64, q UInt32) ENGINE = MergeTree ORDER BY id SETTINGS min_rows_for_wide_part = 1000000000, min_bytes_for_wide_part = 1000000000, skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns';
INSERT INTO t_alter_previous_commands_readd VALUES (1, 0);
ALTER TABLE t_alter_previous_commands_readd RENAME COLUMN q TO r, DROP COLUMN r, ADD COLUMN IF NOT EXISTS q UInt32 DEFAULT 7;
SELECT id, q FROM t_alter_previous_commands_readd;
DROP TABLE t_alter_previous_commands_readd;

-- And when the renamed column is cleared instead of dropped: the column computed from it is computed again.
CREATE TABLE t_alter_previous_commands_readd (id UInt64, q UInt32, c UInt32 MATERIALIZED q + 1) ENGINE = MergeTree ORDER BY id SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns';
INSERT INTO t_alter_previous_commands_readd (id, q) VALUES (1, 0);
ALTER TABLE t_alter_previous_commands_readd MODIFY COLUMN q UInt32 DEFAULT 99;
ALTER TABLE t_alter_previous_commands_readd RENAME COLUMN q TO r, CLEAR COLUMN r, ADD COLUMN IF NOT EXISTS q UInt32 DEFAULT 7;
SELECT id, r, q, c FROM t_alter_previous_commands_readd;
DROP TABLE t_alter_previous_commands_readd;

CREATE TABLE t_alter_previous_commands_readd (id UInt64, q UInt32, c UInt32 MATERIALIZED q + 1) ENGINE = MergeTree ORDER BY id SETTINGS min_rows_for_wide_part = 1000000000, min_bytes_for_wide_part = 1000000000, skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns';
INSERT INTO t_alter_previous_commands_readd (id, q) VALUES (1, 0);
ALTER TABLE t_alter_previous_commands_readd MODIFY COLUMN q UInt32 DEFAULT 99;
ALTER TABLE t_alter_previous_commands_readd RENAME COLUMN q TO r, CLEAR COLUMN r, ADD COLUMN IF NOT EXISTS q UInt32 DEFAULT 7;
SELECT id, r, q, c FROM t_alter_previous_commands_readd;
DROP TABLE t_alter_previous_commands_readd;

-- And when a later command renames another column with the mark to the old name of the cleared one.
CREATE TABLE t_alter_previous_commands_readd (id UInt64, q UInt32, x UInt32) ENGINE = MergeTree ORDER BY id SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns';
INSERT INTO t_alter_previous_commands_readd VALUES (1, 0, 0);
ALTER TABLE t_alter_previous_commands_readd MODIFY COLUMN q UInt32 DEFAULT 99;
ALTER TABLE t_alter_previous_commands_readd RENAME COLUMN q TO r, CLEAR COLUMN r, RENAME COLUMN x TO q;
SELECT id, r, q FROM t_alter_previous_commands_readd;
DROP TABLE t_alter_previous_commands_readd;

CREATE TABLE t_alter_previous_commands_readd (id UInt64, q UInt32, x UInt32) ENGINE = MergeTree ORDER BY id SETTINGS min_rows_for_wide_part = 1000000000, min_bytes_for_wide_part = 1000000000, skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns';
INSERT INTO t_alter_previous_commands_readd VALUES (1, 0, 0);
ALTER TABLE t_alter_previous_commands_readd MODIFY COLUMN q UInt32 DEFAULT 99;
ALTER TABLE t_alter_previous_commands_readd RENAME COLUMN q TO r, CLEAR COLUMN r, RENAME COLUMN x TO q;
SELECT id, r, q FROM t_alter_previous_commands_readd;
DROP TABLE t_alter_previous_commands_readd;

CREATE TABLE t_alter_previous_commands_readd (id UInt64, n Nested(a UInt32)) ENGINE = MergeTree ORDER BY id SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_alter_previous_commands_readd VALUES (1, [42]);
ALTER TABLE t_alter_previous_commands_readd DROP COLUMN n, ADD COLUMN n Nested(a UInt32), RENAME COLUMN `n.a` TO `n.c`;
SELECT id, `n.c` FROM t_alter_previous_commands_readd;
DROP TABLE t_alter_previous_commands_readd;

CREATE TABLE t_alter_previous_commands_readd (id UInt64, n Nested(a UInt32)) ENGINE = MergeTree ORDER BY id SETTINGS min_rows_for_wide_part = 1000000000, min_bytes_for_wide_part = 1000000000;
INSERT INTO t_alter_previous_commands_readd VALUES (1, [42]);
ALTER TABLE t_alter_previous_commands_readd DROP COLUMN n, ADD COLUMN n Nested(a UInt32), RENAME COLUMN `n.a` TO `n.c`;
SELECT id, `n.c` FROM t_alter_previous_commands_readd;
DROP TABLE t_alter_previous_commands_readd;

CREATE TABLE t_alter_previous_commands_readd (id UInt64, q UInt32) ENGINE = Memory;
ALTER TABLE t_alter_previous_commands_readd DROP COLUMN q, ADD COLUMN q UInt32, RENAME COLUMN q TO r;
SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 't_alter_previous_commands_readd' ORDER BY position;
DROP TABLE t_alter_previous_commands_readd;

-- A column renamed and then dropped by the same ALTER is dropped under the name the part stores it, so a column of
-- that name added again starts empty in a wide part instead of reading the data of the dropped column.
CREATE TABLE t_alter_previous_commands_renamed (id UInt64, q UInt32) ENGINE = MergeTree ORDER BY id SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_alter_previous_commands_renamed VALUES (1, 42);
ALTER TABLE t_alter_previous_commands_renamed RENAME COLUMN q TO r, DROP COLUMN r, ADD COLUMN r UInt32 DEFAULT 7 SETTINGS alter_sync = 2;
SELECT id, r FROM t_alter_previous_commands_renamed;
SELECT count() FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_alter_previous_commands_renamed' AND active AND column IN ('q', 'r');
OPTIMIZE TABLE t_alter_previous_commands_renamed FINAL;
SELECT id, r FROM t_alter_previous_commands_renamed;
DROP TABLE t_alter_previous_commands_renamed;

CREATE TABLE t_alter_previous_commands_renamed (id UInt64, q UInt32) ENGINE = MergeTree ORDER BY id SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_alter_previous_commands_renamed VALUES (1, 42);
ALTER TABLE t_alter_previous_commands_renamed RENAME COLUMN q TO r, DROP COLUMN IF EXISTS r, ADD COLUMN IF NOT EXISTS r UInt32 DEFAULT 7 SETTINGS alter_sync = 2;
SELECT id, r FROM t_alter_previous_commands_renamed;
DROP TABLE t_alter_previous_commands_renamed;

CREATE TABLE t_alter_previous_commands_renamed (id UInt64, n Nested(a UInt32, b UInt32)) ENGINE = MergeTree ORDER BY id SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_alter_previous_commands_renamed VALUES (1, [11], [42]);
ALTER TABLE t_alter_previous_commands_renamed RENAME COLUMN `n.a` TO `n.c`, DROP COLUMN n, ADD COLUMN IF NOT EXISTS `n.c` Array(UInt32) SETTINGS alter_sync = 2;
SELECT id, `n.c` FROM t_alter_previous_commands_renamed;
DROP TABLE t_alter_previous_commands_renamed;

-- The drop takes the place of the rename, so a column renamed to the freed name is not dropped with it.
CREATE TABLE t_alter_previous_commands_renamed (id UInt64, q UInt32, p UInt32) ENGINE = MergeTree ORDER BY id SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_alter_previous_commands_renamed VALUES (1, 42, 5);
ALTER TABLE t_alter_previous_commands_renamed RENAME COLUMN q TO r, RENAME COLUMN p TO q, DROP COLUMN r SETTINGS alter_sync = 2;
SELECT * FROM t_alter_previous_commands_renamed;
DROP TABLE t_alter_previous_commands_renamed;

CREATE TABLE t_alter_previous_commands_renamed (id UInt64, q UInt32, p UInt32) ENGINE = MergeTree ORDER BY id SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_alter_previous_commands_renamed VALUES (1, 42, 5);
ALTER TABLE t_alter_previous_commands_renamed RENAME COLUMN q TO r, RENAME COLUMN p TO q, DROP COLUMN q SETTINGS alter_sync = 2;
SELECT * FROM t_alter_previous_commands_renamed;
DROP TABLE t_alter_previous_commands_renamed;

-- The check that a part keeps a column follows the renames of the ALTER: the drop of `r` removes the only stored column.
CREATE TABLE t_alter_previous_commands_single (q UInt32) ENGINE = MergeTree ORDER BY tuple() SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_alter_previous_commands_single VALUES (42);
ALTER TABLE t_alter_previous_commands_single RENAME COLUMN q TO r, DROP COLUMN r, ADD COLUMN r UInt32 DEFAULT 7 SETTINGS alter_sync = 2; -- { serverError BAD_ARGUMENTS }
SELECT * FROM t_alter_previous_commands_single;
DROP TABLE t_alter_previous_commands_single;

CREATE TABLE t_alter_previous_commands_single (q UInt32) ENGINE = MergeTree ORDER BY tuple() SETTINGS min_rows_for_wide_part = 1000000000, min_bytes_for_wide_part = 1000000000;
INSERT INTO t_alter_previous_commands_single VALUES (42);
ALTER TABLE t_alter_previous_commands_single RENAME COLUMN q TO r, DROP COLUMN r, ADD COLUMN r UInt32 DEFAULT 7 SETTINGS alter_sync = 2; -- { serverError BAD_ARGUMENTS }
SELECT * FROM t_alter_previous_commands_single;
DROP TABLE t_alter_previous_commands_single;

-- The drop of `q` added by the statement removes no stored column: the data stays as `r`.
CREATE TABLE t_alter_previous_commands_single (q UInt32) ENGINE = MergeTree ORDER BY tuple() SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_alter_previous_commands_single VALUES (42);
ALTER TABLE t_alter_previous_commands_single RENAME COLUMN q TO r, ADD COLUMN q UInt32 DEFAULT 7, DROP COLUMN q SETTINGS alter_sync = 2;
SELECT * FROM t_alter_previous_commands_single;
DROP TABLE t_alter_previous_commands_single;

CREATE TABLE t_alter_previous_commands_single (q UInt32) ENGINE = MergeTree ORDER BY tuple() SETTINGS min_rows_for_wide_part = 1000000000, min_bytes_for_wide_part = 1000000000;
INSERT INTO t_alter_previous_commands_single VALUES (42);
ALTER TABLE t_alter_previous_commands_single RENAME COLUMN q TO r, ADD COLUMN q UInt32 DEFAULT 7, DROP COLUMN q SETTINGS alter_sync = 2;
SELECT * FROM t_alter_previous_commands_single;
DROP TABLE t_alter_previous_commands_single;

-- The same while the mutation is pending.
CREATE TABLE t_alter_previous_commands_single (q UInt32) ENGINE = MergeTree ORDER BY tuple() SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_alter_previous_commands_single VALUES (42);
SYSTEM STOP MERGES t_alter_previous_commands_single;
ALTER TABLE t_alter_previous_commands_single RENAME COLUMN q TO r, ADD COLUMN q UInt32 DEFAULT 7, DROP COLUMN q SETTINGS alter_sync = 0;
SELECT * FROM t_alter_previous_commands_single;
SELECT uniqExact(mutation_id) FROM system.mutations WHERE database = currentDatabase() AND table = 't_alter_previous_commands_single' AND NOT is_done;
DROP TABLE t_alter_previous_commands_single;

-- DROP COLUMN IF EXISTS of the name the statement renamed away removes no stored column.
CREATE TABLE t_alter_previous_commands_single (q UInt32) ENGINE = MergeTree ORDER BY tuple() SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_alter_previous_commands_single VALUES (42);
ALTER TABLE t_alter_previous_commands_single RENAME COLUMN q TO r, DROP COLUMN IF EXISTS q SETTINGS alter_sync = 2;
SELECT r FROM t_alter_previous_commands_single;
DROP TABLE t_alter_previous_commands_single;

-- With flatten_nested = 0 the added Nested is the one column `n`, so the drop of `n.a` removes `x`, the only stored column.
CREATE TABLE t_alter_previous_commands_single (x UInt32) ENGINE = MergeTree ORDER BY tuple() SETTINGS share_nested_offsets = 0, min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_alter_previous_commands_single VALUES (42);
ALTER TABLE t_alter_previous_commands_single ADD COLUMN n Nested(a UInt32), RENAME COLUMN x TO `n.a`, DROP COLUMN `n.a` SETTINGS flatten_nested = 0, alter_sync = 2; -- { serverError BAD_ARGUMENTS }
SELECT * FROM t_alter_previous_commands_single;
DROP TABLE t_alter_previous_commands_single;

-- With flatten_nested = 1 the added Nested is the column `n.a`, so `x`, the only stored column, can be renamed to `n` and dropped.
CREATE TABLE t_alter_previous_commands_single (x UInt32) ENGINE = MergeTree ORDER BY tuple() SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_alter_previous_commands_single VALUES (42);
ALTER TABLE t_alter_previous_commands_single ADD COLUMN n Nested(a UInt32), RENAME COLUMN x TO n, DROP COLUMN n SETTINGS flatten_nested = 1, alter_sync = 2; -- { serverError BAD_ARGUMENTS }
SELECT * FROM t_alter_previous_commands_single;
DROP TABLE t_alter_previous_commands_single;

-- https://github.com/ClickHouse/ClickHouse/issues/117824: ADD COLUMN IF NOT EXISTS adds back the column that DROP COLUMN
-- IF EXISTS of the same statement drops.
CREATE TABLE t_alter_previous_commands_if (k UInt64, x UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_alter_previous_commands_if VALUES (1, 42);
ALTER TABLE t_alter_previous_commands_if DROP COLUMN IF EXISTS x, ADD COLUMN IF NOT EXISTS x String SETTINGS alter_sync = 2;
SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 't_alter_previous_commands_if' ORDER BY position;
SELECT * FROM t_alter_previous_commands_if;
DROP TABLE t_alter_previous_commands_if;

-- CLEAR COLUMN keeps the column for the later commands of the statement.
CREATE TABLE t_alter_previous_commands_clear (id UInt64, q UInt32, r UInt32, `n.c` Array(UInt32)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_alter_previous_commands_clear VALUES (1, 42, 43, [44]);
ALTER TABLE t_alter_previous_commands_clear CLEAR COLUMN IF EXISTS n, ADD COLUMN IF NOT EXISTS n Nested(a UInt32), RENAME COLUMN `n.a` TO `n.c`; -- { serverError NOT_FOUND_COLUMN_IN_BLOCK }
ALTER TABLE t_alter_previous_commands_clear CLEAR COLUMN q, RENAME COLUMN r TO q; -- { serverError DUPLICATE_COLUMN }
ALTER TABLE t_alter_previous_commands_clear CLEAR COLUMN q, RENAME COLUMN IF EXISTS q TO s; -- { serverError NOT_IMPLEMENTED }
ALTER TABLE t_alter_previous_commands_clear CLEAR COLUMN q, ADD COLUMN s UInt32 AFTER q SETTINGS alter_sync = 2;
SELECT * FROM t_alter_previous_commands_clear;
DROP TABLE t_alter_previous_commands_clear;

-- The same for the members of a cleared Nested group.
CREATE TABLE t_alter_previous_commands_clear_group (id UInt64, n Nested(a UInt32, b UInt32)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_alter_previous_commands_clear_group VALUES (1, [11], [42]);
ALTER TABLE t_alter_previous_commands_clear_group CLEAR COLUMN n, RENAME COLUMN `n.a` TO `n.c`; -- { serverError NOT_IMPLEMENTED }
SELECT * FROM t_alter_previous_commands_clear_group;
DROP TABLE t_alter_previous_commands_clear_group;

-- A column dropped and added again by the same ALTER is not stored in the part, so a later drop or clear of it does not
-- remove the offsets that the remaining column of the Nested still uses.
CREATE TABLE t_alter_previous_commands_nested (id UInt64, n Nested(a UInt32, b UInt32)) ENGINE = MergeTree ORDER BY id SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_alter_previous_commands_nested VALUES (1, [11], [42]);
ALTER TABLE t_alter_previous_commands_nested DROP COLUMN `n.a`, ADD COLUMN IF NOT EXISTS `n.a` Array(UInt32), DROP COLUMN IF EXISTS `n.a` SETTINGS alter_sync = 2;
SELECT id, `n.b` FROM t_alter_previous_commands_nested;
CHECK TABLE t_alter_previous_commands_nested SETTINGS check_query_single_value_result = 1;
DROP TABLE t_alter_previous_commands_nested;

CREATE TABLE t_alter_previous_commands_nested (id UInt64, n Nested(a UInt32, b UInt32)) ENGINE = MergeTree ORDER BY id SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_alter_previous_commands_nested VALUES (1, [11], [42]);
ALTER TABLE t_alter_previous_commands_nested DROP COLUMN `n.a`, ADD COLUMN `n.a` Array(UInt32), CLEAR COLUMN `n.a` SETTINGS alter_sync = 2;
SELECT id, `n.a`, `n.b` FROM t_alter_previous_commands_nested;
CHECK TABLE t_alter_previous_commands_nested SETTINGS check_query_single_value_result = 1;
DROP TABLE t_alter_previous_commands_nested;

-- The same for a drop or clear of a column that an earlier command of the statement clears.
CREATE TABLE t_alter_previous_commands_nested (id UInt64, n Nested(a UInt32, b UInt32)) ENGINE = MergeTree ORDER BY id SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_alter_previous_commands_nested VALUES (1, [11], [42]);
ALTER TABLE t_alter_previous_commands_nested CLEAR COLUMN `n.a`, DROP COLUMN `n.a` SETTINGS alter_sync = 2;
SELECT id, `n.b` FROM t_alter_previous_commands_nested;
CHECK TABLE t_alter_previous_commands_nested SETTINGS check_query_single_value_result = 1;
DROP TABLE t_alter_previous_commands_nested;

CREATE TABLE t_alter_previous_commands_nested (id UInt64, n Nested(a UInt32, b UInt32)) ENGINE = MergeTree ORDER BY id SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_alter_previous_commands_nested VALUES (1, [11], [42]);
ALTER TABLE t_alter_previous_commands_nested CLEAR COLUMN `n.a`, CLEAR COLUMN `n.a` SETTINGS alter_sync = 2;
SELECT id, `n.a`, `n.b` FROM t_alter_previous_commands_nested;
CHECK TABLE t_alter_previous_commands_nested SETTINGS check_query_single_value_result = 1;
DROP TABLE t_alter_previous_commands_nested;

-- The drop of a stored column does not remove the mark of default values that a later command renames to its name.
CREATE TABLE t_alter_previous_commands_marker (id UInt64, q UInt32, x UInt32) ENGINE = MergeTree ORDER BY id SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns', ratio_of_defaults_for_sparse_serialization = 1.0, enable_block_number_column = 0, enable_block_offset_column = 0;
INSERT INTO t_alter_previous_commands_marker VALUES (1, 42, 0);
SELECT groupArray(column) FROM (SELECT column FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_alter_previous_commands_marker' AND active ORDER BY column);
ALTER TABLE t_alter_previous_commands_marker DROP COLUMN q, RENAME COLUMN x TO q SETTINGS alter_sync = 2;
SELECT * FROM t_alter_previous_commands_marker;
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_alter_previous_commands_marker' AND NOT is_done;
ALTER TABLE t_alter_previous_commands_marker MODIFY COLUMN q UInt32 DEFAULT 7 SETTINGS alter_sync = 2;
SELECT * FROM t_alter_previous_commands_marker;
DETACH TABLE t_alter_previous_commands_marker;
ATTACH TABLE t_alter_previous_commands_marker;
SELECT * FROM t_alter_previous_commands_marker;
DROP TABLE t_alter_previous_commands_marker;

CREATE TABLE t_alter_previous_commands_marker (id UInt64, q UInt32, x UInt32) ENGINE = MergeTree ORDER BY id SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns', ratio_of_defaults_for_sparse_serialization = 1.0, enable_block_number_column = 0, enable_block_offset_column = 0;
INSERT INTO t_alter_previous_commands_marker VALUES (1, 42, 0);
ALTER TABLE t_alter_previous_commands_marker RENAME COLUMN q TO r, RENAME COLUMN x TO q SETTINGS alter_sync = 2;
SELECT id, q, r FROM t_alter_previous_commands_marker;
DROP TABLE t_alter_previous_commands_marker;

CREATE TABLE t_alter_previous_commands_marker (id UInt64, q UInt32, x UInt32) ENGINE = MergeTree ORDER BY id SETTINGS min_rows_for_wide_part = 1000000000, min_bytes_for_wide_part = 1000000000, skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns', ratio_of_defaults_for_sparse_serialization = 1.0, enable_block_number_column = 0, enable_block_offset_column = 0;
INSERT INTO t_alter_previous_commands_marker VALUES (1, 42, 0);
ALTER TABLE t_alter_previous_commands_marker DROP COLUMN q, RENAME COLUMN x TO q SETTINGS alter_sync = 2;
ALTER TABLE t_alter_previous_commands_marker MODIFY COLUMN q UInt32 DEFAULT 7 SETTINGS alter_sync = 2;
SELECT * FROM t_alter_previous_commands_marker;
DROP TABLE t_alter_previous_commands_marker;

CREATE TABLE t_alter_previous_commands_marker (id UInt64, q UInt32, x UInt32) ENGINE = MergeTree ORDER BY id SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns', ratio_of_defaults_for_sparse_serialization = 1.0, enable_block_number_column = 0, enable_block_offset_column = 0;
INSERT INTO t_alter_previous_commands_marker VALUES (1, 42, 0);
ALTER TABLE t_alter_previous_commands_marker RENAME COLUMN q TO r, DROP COLUMN r, ADD COLUMN r UInt32 DEFAULT 7, RENAME COLUMN x TO q SETTINGS alter_sync = 2;
SELECT id, q, r FROM t_alter_previous_commands_marker;
DROP TABLE t_alter_previous_commands_marker;

-- The stored members of a Nested group are dropped also when its first member is an ALIAS.
CREATE TABLE t_alter_previous_commands_alias_group (id UInt64, `n.a` Array(UInt32) ALIAS [toUInt32(id)], `n.b` Array(UInt32)) ENGINE = MergeTree ORDER BY id SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_alter_previous_commands_alias_group (id, `n.b`) VALUES (1, [42]);
ALTER TABLE t_alter_previous_commands_alias_group DROP COLUMN n, ADD COLUMN IF NOT EXISTS n Nested(b UInt32) SETTINGS alter_sync = 2;
SELECT id, `n.b` FROM t_alter_previous_commands_alias_group;
DROP TABLE t_alter_previous_commands_alias_group;

-- A Nested group is dropped in the column order the previous commands leave, so this drop removes every column of the part.
CREATE TABLE t_alter_previous_commands_group_order (n Nested(a UInt32, b UInt32)) ENGINE = MergeTree ORDER BY tuple() SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, enable_block_number_column = 0, enable_block_offset_column = 0;
INSERT INTO t_alter_previous_commands_group_order VALUES ([11], [42]);
ALTER TABLE t_alter_previous_commands_group_order ADD COLUMN gap UInt32 AFTER `n.a`;
ALTER TABLE t_alter_previous_commands_group_order MODIFY COLUMN `n.b` Array(UInt32) AFTER `n.a`, DROP COLUMN n SETTINGS alter_sync = 2; -- { serverError BAD_ARGUMENTS }
SELECT * FROM t_alter_previous_commands_group_order;
DROP TABLE t_alter_previous_commands_group_order;

-- A missing-column marker renamed to the name of a dropped column is dropped by a later command also in a compact part.
CREATE TABLE t_alter_previous_commands_marker (id UInt64, q UInt32, x UInt32) ENGINE = MergeTree ORDER BY id SETTINGS min_rows_for_wide_part = 1000000000, min_bytes_for_wide_part = 1000000000, skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns', ratio_of_defaults_for_sparse_serialization = 1.0, enable_block_number_column = 0, enable_block_offset_column = 0;
INSERT INTO t_alter_previous_commands_marker VALUES (1, 42, 0);
ALTER TABLE t_alter_previous_commands_marker DROP COLUMN q, RENAME COLUMN x TO q, DROP COLUMN q, ADD COLUMN IF NOT EXISTS x UInt32 DEFAULT 7 SETTINGS alter_sync = 2;
SELECT id, x FROM t_alter_previous_commands_marker;
DROP TABLE t_alter_previous_commands_marker;

-- A drop of a Nested group frees the names of the columns it removes, so this statement removes every column of the part.
CREATE TABLE t_alter_previous_commands_group_order (n Nested(a UInt32, b UInt32)) ENGINE = MergeTree ORDER BY tuple() SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, enable_block_number_column = 0, enable_block_offset_column = 0;
INSERT INTO t_alter_previous_commands_group_order VALUES ([11], [42]);
ALTER TABLE t_alter_previous_commands_group_order ADD COLUMN gap UInt32 AFTER `n.a`;
ALTER TABLE t_alter_previous_commands_group_order DROP COLUMN n, RENAME COLUMN `n.b` TO `n.a`, DROP COLUMN `n.a` SETTINGS alter_sync = 2; -- { serverError BAD_ARGUMENTS }
SELECT * FROM t_alter_previous_commands_group_order;
DROP TABLE t_alter_previous_commands_group_order;

-- A Nested group dropped after a reorder of its columns must not drop a key column.
CREATE TABLE t_alter_previous_commands_group_key (id UInt64, n Nested(a UInt32, b UInt32)) ENGINE = MergeTree ORDER BY length(`n.b`) SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_alter_previous_commands_group_key VALUES (1, [11], [42]);
ALTER TABLE t_alter_previous_commands_group_key ADD COLUMN gap UInt32 AFTER `n.a`;
ALTER TABLE t_alter_previous_commands_group_key MODIFY COLUMN `n.b` Array(UInt32) AFTER `n.a`, DROP COLUMN n, ADD COLUMN IF NOT EXISTS n Nested(b UInt32) SETTINGS alter_sync = 2; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
SELECT * FROM t_alter_previous_commands_group_key;
DROP TABLE t_alter_previous_commands_group_key;

-- Nor a special column of the engine.
CREATE TABLE t_alter_previous_commands_group_sign (`n.a` UInt32, gap UInt32, `n.sign` Int8) ENGINE = CollapsingMergeTree(`n.sign`) ORDER BY tuple();
INSERT INTO t_alter_previous_commands_group_sign VALUES (42, 7, 1);
ALTER TABLE t_alter_previous_commands_group_sign MODIFY COLUMN `n.sign` Int8 AFTER `n.a`, DROP COLUMN n SETTINGS alter_sync = 2; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
SELECT * FROM t_alter_previous_commands_group_sign;
DROP TABLE t_alter_previous_commands_group_sign;

-- A subcolumn that a type change of its column removes does not exist for the later commands.
CREATE TABLE t_alter_previous_commands_subcolumn (id UInt64, z Tuple(UInt32, String)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_alter_previous_commands_subcolumn VALUES (1, (5, 'q'));
ALTER TABLE t_alter_previous_commands_subcolumn MODIFY COLUMN z String, MODIFY COLUMN `z.1` UInt256; -- { serverError NOT_FOUND_COLUMN_IN_BLOCK }
ALTER TABLE t_alter_previous_commands_subcolumn MODIFY COLUMN z String, MODIFY COLUMN IF EXISTS `z.1` UInt256 SETTINGS alter_sync = 2;
SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 't_alter_previous_commands_subcolumn' ORDER BY position;
SELECT * FROM t_alter_previous_commands_subcolumn;
DROP TABLE t_alter_previous_commands_subcolumn;

-- The same for a codec of the removed subcolumn.
CREATE TABLE t_alter_previous_commands_subcolumn_codec (id UInt64, e Tuple(x UInt8, y UInt8, z UInt8)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_alter_previous_commands_subcolumn_codec VALUES (1, (1, 2, 3));
ALTER TABLE t_alter_previous_commands_subcolumn_codec MODIFY COLUMN e Tuple(x UInt8, y UInt8), MODIFY COLUMN IF EXISTS `e.z` CODEC(LZ4HC(4)) SETTINGS enable_subcolumn_codecs = 1, alter_sync = 2;
SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 't_alter_previous_commands_subcolumn_codec' ORDER BY position;
SELECT position(create_table_query, 'CODEC') FROM system.tables WHERE database = currentDatabase() AND name = 't_alter_previous_commands_subcolumn_codec';
SELECT * FROM t_alter_previous_commands_subcolumn_codec;
DROP TABLE t_alter_previous_commands_subcolumn_codec;

-- A drop of a Nested group keeps a column declared apart under a name with the same prefix, on compact and packed parts too.
CREATE TABLE t_alter_previous_commands_group_apart (p UInt8, n Nested(a UInt32, b UInt32), x UInt8, `n.z` UInt8) ENGINE = MergeTree ORDER BY p
SETTINGS min_rows_for_wide_part = 1000000000, min_bytes_for_wide_part = 1000000000, min_bytes_for_full_part_storage = 0;
INSERT INTO t_alter_previous_commands_group_apart VALUES (1, [1, 2], [3, 4], 9, 5);
ALTER TABLE t_alter_previous_commands_group_apart DROP COLUMN n SETTINGS alter_sync = 2;
SELECT * FROM t_alter_previous_commands_group_apart;
DROP TABLE t_alter_previous_commands_group_apart;

CREATE TABLE t_alter_previous_commands_group_apart (p UInt8, n Nested(a UInt32, b UInt32), x UInt8, `n.z` UInt8) ENGINE = MergeTree ORDER BY p
SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 1000000000;
INSERT INTO t_alter_previous_commands_group_apart VALUES (1, [1, 2], [3, 4], 9, 5);
ALTER TABLE t_alter_previous_commands_group_apart DROP COLUMN n SETTINGS alter_sync = 2;
SELECT * FROM t_alter_previous_commands_group_apart;
DROP TABLE t_alter_previous_commands_group_apart;
