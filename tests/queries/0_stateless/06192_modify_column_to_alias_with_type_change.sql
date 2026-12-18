-- MODIFY COLUMN that turns a stored column into ALIAS of another type changes metadata only.
-- It is refused when the old data would still be read: the column becomes EPHEMERAL, or a skip index or projection reads it.
-- When a later command of the same ALTER changes the column again (not only its comment), the data is converted as before.
-- A MODIFY COLUMN to ALIAS is refused while an unfinished mutation reads the column, also through a subcolumn or another ALIAS.

SET mutations_sync = 2;

DROP TABLE IF EXISTS t_alias_type;
DROP TABLE IF EXISTS t_ephemeral_type;
DROP TABLE IF EXISTS t_lc_alias_type;
DROP TABLE IF EXISTS t_alias_and_conversion;
DROP TABLE IF EXISTS t_alias_projection;
DROP TABLE IF EXISTS t_alias_index;
DROP TABLE IF EXISTS t_alias_implicit_index;
DROP TABLE IF EXISTS t_alias_then_default;
DROP TABLE IF EXISTS t_alias_then_ephemeral;
DROP TABLE IF EXISTS t_alias_then_stored;
DROP TABLE IF EXISTS t_alias_then_comment;
DROP TABLE IF EXISTS t_alias_pending_mutation;
DROP TABLE IF EXISTS t_alias_pending_indirect;
DROP TABLE IF EXISTS t_alias_pending_subcolumn;
DROP TABLE IF EXISTS t_alias_then_nested_group;

CREATE TABLE t_alias_type (a Int32, b Int32) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_alias_type VALUES (1, 10);
ALTER TABLE t_alias_type MODIFY COLUMN b Int64 ALIAS a + 100;
SELECT a, b, toTypeName(b) FROM t_alias_type;
SELECT type, default_kind, default_expression FROM system.columns WHERE database = currentDatabase() AND table = 't_alias_type' AND name = 'b';
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_alias_type';
DETACH TABLE t_alias_type;
ATTACH TABLE t_alias_type;
SELECT a, b, toTypeName(b) FROM t_alias_type;

CREATE TABLE t_ephemeral_type (a Int32, b Int32, c Int32) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_ephemeral_type VALUES (1, 10, 20);
ALTER TABLE t_ephemeral_type MODIFY COLUMN b Int64 EPHEMERAL; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_ephemeral_type MODIFY COLUMN b Int64 EPHEMERAL, MODIFY COLUMN c Int64; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_ephemeral_type MODIFY COLUMN c Int64, MODIFY COLUMN b Int64 EPHEMERAL; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
SELECT name, type, default_kind FROM system.columns WHERE database = currentDatabase() AND table = 't_ephemeral_type' ORDER BY position;
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_ephemeral_type';
SELECT * FROM t_ephemeral_type;

CREATE TABLE t_lc_alias_type (a Int32, b LowCardinality(String)) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_lc_alias_type VALUES (1, 'x');
ALTER TABLE t_lc_alias_type MODIFY COLUMN b Int64 ALIAS a + 100 SETTINGS allow_non_metadata_alters = 0;
SELECT a, b FROM t_lc_alias_type;

CREATE TABLE t_alias_and_conversion (a Int32, b Int32, c Int32) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_alias_and_conversion VALUES (1, 10, 20);
ALTER TABLE t_alias_and_conversion MODIFY COLUMN b Int64 ALIAS a + 100, MODIFY COLUMN c Int64;
SELECT a, b, c, toTypeName(c) FROM t_alias_and_conversion;
SELECT type FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_alias_and_conversion' AND column = 'c' AND active;

CREATE TABLE t_alias_projection (a Int32, b Int32, PROJECTION p (SELECT a, b ORDER BY b)) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 1;
INSERT INTO t_alias_projection SELECT number, 100000 - number FROM numbers(10);
ALTER TABLE t_alias_projection MODIFY COLUMN b Int64 ALIAS a + 100; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
SELECT type, default_kind FROM system.columns WHERE database = currentDatabase() AND table = 't_alias_projection' AND name = 'b';
ALTER TABLE t_alias_projection MODIFY COLUMN b Int64 ALIAS a + 100, DROP PROJECTION p;
SELECT a, b FROM t_alias_projection WHERE b = 101;

CREATE TABLE t_alias_index (a Int32, b Int32, INDEX ix b TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY a SETTINGS alter_column_secondary_index_mode = 'throw';
INSERT INTO t_alias_index VALUES (1, 10);
ALTER TABLE t_alias_index MODIFY COLUMN b Int64 ALIAS a + 100; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_alias_index MODIFY SETTING alter_column_secondary_index_mode = 'rebuild';
ALTER TABLE t_alias_index MODIFY COLUMN b Int64 ALIAS a + 100; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
SELECT type, default_kind FROM system.columns WHERE database = currentDatabase() AND table = 't_alias_index' AND name = 'b';
ALTER TABLE t_alias_index MODIFY COLUMN b Int64 ALIAS a + 100, DROP INDEX ix;
SELECT a, b FROM t_alias_index WHERE b = 101;

CREATE TABLE t_alias_implicit_index (a Int32, b Int32) ENGINE = MergeTree ORDER BY a SETTINGS add_minmax_index_for_numeric_columns = 1;
INSERT INTO t_alias_implicit_index VALUES (1, 10);
ALTER TABLE t_alias_implicit_index MODIFY COLUMN b Int64 ALIAS a + 100; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
SELECT a, b FROM t_alias_implicit_index WHERE b = 10;

CREATE TABLE t_alias_then_default (a Int32, b Array(Int32)) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_alias_then_default VALUES (1, [123]);
ALTER TABLE t_alias_then_default MODIFY COLUMN b Int64 ALIAS a + 100, MODIFY COLUMN b DEFAULT a + 100; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT type, default_kind FROM system.columns WHERE database = currentDatabase() AND table = 't_alias_then_default' AND name = 'b';
SELECT b FROM t_alias_then_default;

CREATE TABLE t_alias_then_ephemeral (a Int32, b Int32, c Int32) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_alias_then_ephemeral VALUES (1, 10, 20);
ALTER TABLE t_alias_then_ephemeral MODIFY COLUMN b Int64 ALIAS a + 100, MODIFY COLUMN b EPHEMERAL a + 100, MODIFY COLUMN c Int64; -- { serverError NO_SUCH_COLUMN_IN_TABLE }
SELECT name, type, default_kind FROM system.columns WHERE database = currentDatabase() AND table = 't_alias_then_ephemeral' ORDER BY position;
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_alias_then_ephemeral';

CREATE TABLE t_alias_then_stored (a Int32, b Int32, c Int32) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_alias_then_stored VALUES (1, 10, 20);
ALTER TABLE t_alias_then_stored MODIFY COLUMN b Int64 ALIAS a + 100, MODIFY COLUMN b DEFAULT a + 100, MODIFY COLUMN c Int64 ALIAS a + 100, MODIFY COLUMN c MATERIALIZED a + 100;
SELECT name, type, default_kind FROM system.columns WHERE database = currentDatabase() AND table = 't_alias_then_stored' AND name IN ('b', 'c') ORDER BY name;
SELECT column, type FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_alias_then_stored' AND column IN ('b', 'c') AND active ORDER BY column;
SELECT a, b, c FROM t_alias_then_stored;

CREATE TABLE t_alias_then_comment (a Int32, b Int32, c Int32) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_alias_then_comment VALUES (1, 10, 20);
ALTER TABLE t_alias_then_comment MODIFY COLUMN b Int64 ALIAS a + 100, MODIFY COLUMN b COMMENT 'x', MODIFY COLUMN c Int64 ALIAS a + 200, COMMENT COLUMN c 'y';
SELECT name, type, default_kind, comment FROM system.columns WHERE database = currentDatabase() AND table = 't_alias_then_comment' AND name IN ('b', 'c') ORDER BY name;
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_alias_then_comment';
SELECT a, b, c FROM t_alias_then_comment;

CREATE TABLE t_alias_pending_mutation (a Int32, b Int32) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_alias_pending_mutation VALUES (1, 42), (2, 101);
SYSTEM STOP MERGES t_alias_pending_mutation;
ALTER TABLE t_alias_pending_mutation DELETE WHERE b = 101 SETTINGS mutations_sync = 0;
ALTER TABLE t_alias_pending_mutation MODIFY COLUMN b Int64 ALIAS a + 100; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_alias_pending_mutation MODIFY COLUMN b Int32 ALIAS a + 100; -- { serverError BAD_ARGUMENTS }
SELECT type, default_kind FROM system.columns WHERE database = currentDatabase() AND table = 't_alias_pending_mutation' AND name = 'b';
SYSTEM START MERGES t_alias_pending_mutation;
-- Waits for the pending DELETE as well.
ALTER TABLE t_alias_pending_mutation DELETE WHERE a = -1;
SELECT a, b FROM t_alias_pending_mutation;
ALTER TABLE t_alias_pending_mutation MODIFY COLUMN b Int64 ALIAS a + 100;
SELECT a, b, toTypeName(b) FROM t_alias_pending_mutation;

CREATE TABLE t_alias_pending_indirect (a Int32, b Int32, c Int32 ALIAS b) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_alias_pending_indirect VALUES (1, 42), (2, 101);
SYSTEM STOP MERGES t_alias_pending_indirect;
ALTER TABLE t_alias_pending_indirect DELETE WHERE c = 101 SETTINGS mutations_sync = 0;
ALTER TABLE t_alias_pending_indirect MODIFY COLUMN b Int64 ALIAS a + 100; -- { serverError BAD_ARGUMENTS }
SYSTEM START MERGES t_alias_pending_indirect;
ALTER TABLE t_alias_pending_indirect DELETE WHERE a = -1;
SELECT a, b, c FROM t_alias_pending_indirect;

CREATE TABLE t_alias_pending_subcolumn (a Int32, b Tuple(x Int32)) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_alias_pending_subcolumn VALUES (1, tuple(42)), (2, tuple(101));
SYSTEM STOP MERGES t_alias_pending_subcolumn;
ALTER TABLE t_alias_pending_subcolumn DELETE WHERE b.x = 101 SETTINGS mutations_sync = 0;
ALTER TABLE t_alias_pending_subcolumn MODIFY COLUMN b Tuple(x Int64) ALIAS CAST(tuple(a + 100), 'Tuple(x Int64)'); -- { serverError BAD_ARGUMENTS }
SYSTEM START MERGES t_alias_pending_subcolumn;
ALTER TABLE t_alias_pending_subcolumn DELETE WHERE a = -1;
SELECT a, b.x FROM t_alias_pending_subcolumn;

SET flatten_nested = 1;
CREATE TABLE t_alias_then_nested_group (a Int32, n Nested(b Int32)) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_alias_then_nested_group VALUES (1, [10]);
ALTER TABLE t_alias_then_nested_group MODIFY COLUMN `n.b` Array(Int64) ALIAS [a + 100], DROP COLUMN n, ADD COLUMN n Nested(b Int64, c Int32);
SELECT name, type, default_kind FROM system.columns WHERE database = currentDatabase() AND table = 't_alias_then_nested_group' ORDER BY position;
SELECT type FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_alias_then_nested_group' AND column = 'n.b' AND active;

DROP TABLE t_alias_type;
DROP TABLE t_ephemeral_type;
DROP TABLE t_lc_alias_type;
DROP TABLE t_alias_and_conversion;
DROP TABLE t_alias_projection;
DROP TABLE t_alias_index;
DROP TABLE t_alias_implicit_index;
DROP TABLE t_alias_then_default;
DROP TABLE t_alias_then_ephemeral;
DROP TABLE t_alias_then_stored;
DROP TABLE t_alias_then_comment;
DROP TABLE t_alias_pending_mutation;
DROP TABLE t_alias_pending_indirect;
DROP TABLE t_alias_pending_subcolumn;
DROP TABLE t_alias_then_nested_group;
