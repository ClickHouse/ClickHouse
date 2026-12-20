-- A part written with `skip_empty_columns_on_insert` omits an all-default column `x` and keeps a marker for it. A later
-- DEFAULT, MATERIALIZED or ALIAS expression that reads `x` must see the inserted value, as `SELECT x` does, not the
-- current DEFAULT of `x`. Each table first checks that its part does not store `x`.

DROP TABLE IF EXISTS t_compact;
DROP TABLE IF EXISTS t_wide;
DROP TABLE IF EXISTS t_two_parts;
DROP TABLE IF EXISTS t_default_reads_column;
DROP TABLE IF EXISTS t_pending_rename;
DROP TABLE IF EXISTS t_pending_type_change;
DROP TABLE IF EXISTS t_nullable;
DROP TABLE IF EXISTS t_nested_leaf;

SELECT 'Compact';
CREATE TABLE t_compact (a UInt64, x UInt64) ENGINE = MergeTree ORDER BY a
SETTINGS min_bytes_for_wide_part = '10G', min_rows_for_wide_part = 1000000000, skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns';
INSERT INTO t_compact VALUES (1, 0), (2, 0);
SELECT countIf(column = 'x') FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_compact' AND active;
ALTER TABLE t_compact MODIFY COLUMN x UInt64 DEFAULT 5;
ALTER TABLE t_compact ADD COLUMN d UInt64 DEFAULT x * 10 + 1;
ALTER TABLE t_compact ADD COLUMN m UInt64 MATERIALIZED x * 10 + 2;
ALTER TABLE t_compact ADD COLUMN f UInt64 DEFAULT d + 1;
ALTER TABLE t_compact ADD COLUMN c UInt64 ALIAS d;
SELECT a, d FROM t_compact ORDER BY a;
SELECT d FROM t_compact ORDER BY d;
SELECT a FROM t_compact WHERE d = 1 ORDER BY a;
SELECT a FROM t_compact PREWHERE d = 1 ORDER BY a;
SELECT a, m FROM t_compact ORDER BY a;
SELECT a, f FROM t_compact ORDER BY a;
SELECT a, c FROM t_compact ORDER BY a;
SELECT a, x, d FROM t_compact ORDER BY a;
OPTIMIZE TABLE t_compact FINAL;
SELECT a, d FROM t_compact ORDER BY a;

SELECT 'Wide';
CREATE TABLE t_wide (a UInt64, x UInt64) ENGINE = MergeTree ORDER BY a
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns';
INSERT INTO t_wide VALUES (1, 0);
SELECT countIf(column = 'x') FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_wide' AND active;
ALTER TABLE t_wide MODIFY COLUMN x UInt64 DEFAULT 5;
ALTER TABLE t_wide ADD COLUMN d UInt64 DEFAULT x * 10 + 1;
SELECT a, d FROM t_wide ORDER BY a;

SELECT 'Two parts, one stores x';
CREATE TABLE t_two_parts (a UInt64, x UInt64) ENGINE = MergeTree ORDER BY a
SETTINGS skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns';
SYSTEM STOP MERGES t_two_parts;
INSERT INTO t_two_parts VALUES (1, 0);
INSERT INTO t_two_parts VALUES (2, 3);
SELECT uniqExact(name), countIf(column = 'x') FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_two_parts' AND active;
-- Merges are stopped, so the mutation that freezes the previous default of `x` (see `freeze_column_defaults_on_alter`)
-- stays pending and is applied on the fly; do not wait for it.
ALTER TABLE t_two_parts MODIFY COLUMN x UInt64 DEFAULT 5 SETTINGS alter_sync = 0, mutations_sync = 0;
ALTER TABLE t_two_parts ADD COLUMN d UInt64 DEFAULT x * 10 + 1;
SELECT a, d FROM t_two_parts ORDER BY a;

SELECT 'Current DEFAULT of x reads another column';
CREATE TABLE t_default_reads_column (a UInt64, x UInt64, y UInt64) ENGINE = MergeTree ORDER BY a
SETTINGS skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns';
INSERT INTO t_default_reads_column VALUES (1, 0, 7);
SELECT countIf(column = 'x') FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_default_reads_column' AND active;
ALTER TABLE t_default_reads_column MODIFY COLUMN x UInt64 DEFAULT y + 1;
ALTER TABLE t_default_reads_column ADD COLUMN d UInt64 DEFAULT x * 10 + 1;
SELECT a, x FROM t_default_reads_column ORDER BY a;
SELECT a, d FROM t_default_reads_column ORDER BY a;

SELECT 'Pending RENAME of x';
CREATE TABLE t_pending_rename (a UInt64, x UInt64) ENGINE = MergeTree ORDER BY a
SETTINGS skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns';
INSERT INTO t_pending_rename VALUES (1, 0);
SELECT countIf(column = 'x') FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_pending_rename' AND active;
ALTER TABLE t_pending_rename MODIFY COLUMN x UInt64 DEFAULT 5;
ALTER TABLE t_pending_rename ADD COLUMN d UInt64 DEFAULT x * 10 + 1;
SYSTEM STOP MERGES t_pending_rename;
ALTER TABLE t_pending_rename RENAME COLUMN x TO y SETTINGS alter_sync = 0, mutations_sync = 0;
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_pending_rename' AND NOT is_done;
SELECT a, d FROM t_pending_rename ORDER BY a;

SELECT 'Pending type change of x';
CREATE TABLE t_pending_type_change (a UInt64, x UInt64) ENGINE = MergeTree ORDER BY a
SETTINGS skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns';
INSERT INTO t_pending_type_change VALUES (1, 0);
SELECT countIf(column = 'x') FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_pending_type_change' AND active;
ALTER TABLE t_pending_type_change ADD COLUMN d String DEFAULT concat(toString(x), '!');
SYSTEM STOP MERGES t_pending_type_change;
ALTER TABLE t_pending_type_change MODIFY COLUMN x String DEFAULT 'zz' SETTINGS alter_sync = 0, mutations_sync = 0;
-- With `freeze_column_defaults_on_alter`, the change of the default adds a mutation as well.
SELECT count() > 0 FROM system.mutations WHERE database = currentDatabase() AND table = 't_pending_type_change' AND NOT is_done;
SELECT a, d FROM t_pending_type_change ORDER BY a;

SELECT 'Nullable subcolumn';
CREATE TABLE t_nullable (a UInt64, x Nullable(UInt64)) ENGINE = MergeTree ORDER BY a
SETTINGS skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns';
INSERT INTO t_nullable VALUES (1, NULL);
SELECT countIf(column = 'x') FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_nullable' AND active;
ALTER TABLE t_nullable MODIFY COLUMN x Nullable(UInt64) DEFAULT 5;
ALTER TABLE t_nullable ADD COLUMN d UInt8 DEFAULT x.null;
SELECT a, d FROM t_nullable ORDER BY a;
SELECT a, x, d FROM t_nullable ORDER BY a;

SELECT 'Nested leaf of a wide part, its current DEFAULT reads another column';
CREATE TABLE t_nested_leaf (a UInt64, y String, `n.x` Array(String)) ENGINE = MergeTree ORDER BY a
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns';
INSERT INTO t_nested_leaf VALUES (1, 'CA978112CA1BBDCAFAC231B39A23DC4DA786EFF8147C4E72B9807785AFEE48BB3E23E8160039594A33894F6564E1B1348BBD7A0088D42C4ACB73EEAED59C009D', []);
SELECT countIf(column = 'n.x') FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_nested_leaf' AND active;
ALTER TABLE t_nested_leaf MODIFY COLUMN `n.x` Array(String) DEFAULT [y];
ALTER TABLE t_nested_leaf ADD COLUMN d UInt64 DEFAULT length(`n.x`[1]);
SELECT (SELECT groupArray(`n.x`) FROM t_nested_leaf) = (SELECT arrayMap(t -> t.1, groupArray((`n.x`, y))) FROM t_nested_leaf);
SELECT (SELECT groupArray(d) FROM t_nested_leaf) = (SELECT arrayMap(t -> t.1, groupArray((d, y))) FROM t_nested_leaf);

DROP TABLE t_compact;
DROP TABLE t_wide;
DROP TABLE t_two_parts;
DROP TABLE t_default_reads_column;
DROP TABLE t_pending_rename;
DROP TABLE t_pending_type_change;
DROP TABLE t_nullable;
DROP TABLE t_nested_leaf;
