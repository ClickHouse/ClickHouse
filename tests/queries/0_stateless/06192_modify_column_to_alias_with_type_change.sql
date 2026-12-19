-- MODIFY COLUMN that turns a stored column into ALIAS of another type changes metadata only.
-- It is refused when the old data would still be read: the column becomes EPHEMERAL, or a skip index or projection reads it,
-- also through a default.
-- When a later command of the same ALTER changes the column again (not only its comment), the data is converted as before.
-- A MODIFY COLUMN to ALIAS of another type is refused while any mutation is unfinished.
-- One of the same type is refused while an unfinished mutation reads the column, also through a subcolumn, another ALIAS,
-- a default the part does not store, a MATERIALIZED column or TTL it computes, or a subquery or dictionary, also inside such
-- an expression. A stored column that uses it is read as stored. A table-qualified name reads the column, a lambda argument or a tuple element with its name does not.

SET mutations_sync = 2;

DROP TABLE IF EXISTS t_alias_type;
DROP TABLE IF EXISTS t_ephemeral_type;
DROP TABLE IF EXISTS t_lc_alias_type;
DROP TABLE IF EXISTS t_alias_and_conversion;
DROP TABLE IF EXISTS t_alias_projection;
DROP TABLE IF EXISTS t_alias_projection_default;
DROP TABLE IF EXISTS t_alias_index;
DROP TABLE IF EXISTS t_alias_implicit_index;
DROP TABLE IF EXISTS t_alias_then_default;
DROP TABLE IF EXISTS t_alias_then_ephemeral;
DROP TABLE IF EXISTS t_alias_then_stored;
DROP TABLE IF EXISTS t_alias_then_comment;
DROP TABLE IF EXISTS t_alias_pending_mutation;
DROP TABLE IF EXISTS t_alias_pending_indirect;
DROP TABLE IF EXISTS t_alias_pending_subcolumn;
DROP TABLE IF EXISTS t_alias_pending_dotted;
DROP TABLE IF EXISTS t_alias_pending_dotted_prefix;
DROP TABLE IF EXISTS t_alias_pending_dotted_tuple;
DROP TABLE IF EXISTS t_alias_pending_index_name;
DROP TABLE IF EXISTS t_alias_pending_stored;
DROP TABLE IF EXISTS t_alias_pending_stored_ttl;
DROP TABLE IF EXISTS t_alias_pending_unstored;
DROP TABLE IF EXISTS t_alias_pending_materialize;
DROP TABLE IF EXISTS t_alias_pending_materialize_default;
DROP TABLE IF EXISTS t_alias_pending_update;
DROP TABLE IF EXISTS t_alias_pending_clear;
DROP TABLE IF EXISTS t_alias_pending_ttl;
DROP TABLE IF EXISTS t_alias_pending_column_ttl;
DROP TABLE IF EXISTS t_alias_pending_ttl_materialized;
DROP TABLE IF EXISTS t_alias_pending_nested_clear;
DROP TABLE IF EXISTS t_alias_then_nested_group;
DROP TABLE IF EXISTS t_alias_pending_lambda;
DROP TABLE IF EXISTS t_alias_pending_lambda_body;
DROP TABLE IF EXISTS t_alias_pending_lambda_subquery;
DROP TABLE IF EXISTS t_alias_pending_qualified;
DROP TABLE IF EXISTS t_alias_pending_tuple_field;
DROP TABLE IF EXISTS t_alias_projection_lambda;
DROP TABLE IF EXISTS t_alias_type_pending_unrelated;
DROP VIEW IF EXISTS v_alias_pending_view;
DROP TABLE IF EXISTS t_alias_pending_view;
DROP TABLE IF EXISTS t_alias_pending_update_ttl;
DROP TABLE IF EXISTS t_alias_pending_update_no_ttl;
DROP TABLE IF EXISTS t_alias_pending_dict;
DROP TABLE IF EXISTS t_alias_pending_dict_recalc;
DROP DICTIONARY IF EXISTS d_alias_pending_dict;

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

CREATE TABLE t_alias_projection_default (a Int32, b Int32, c Int32 DEFAULT b, PROJECTION p (SELECT a, c ORDER BY c)) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 1;
INSERT INTO t_alias_projection_default (a, b) VALUES (1, 10), (2, 101);
ALTER TABLE t_alias_projection_default CLEAR COLUMN c;
ALTER TABLE t_alias_projection_default MODIFY COLUMN b Int64 ALIAS a + 100; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
SELECT a FROM t_alias_projection_default WHERE c = 101;
ALTER TABLE t_alias_projection_default MODIFY COLUMN b Int64 ALIAS a + 100, DROP PROJECTION p;
SELECT a FROM t_alias_projection_default WHERE c = 101;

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
ALTER TABLE t_alias_pending_mutation MODIFY COLUMN b Int32 ALIAS a + 100, MODIFY COLUMN b Int32 FIRST; -- { serverError BAD_ARGUMENTS }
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
ALTER TABLE t_alias_pending_indirect MODIFY COLUMN b Int32 ALIAS a + 100; -- { serverError BAD_ARGUMENTS }
SYSTEM START MERGES t_alias_pending_indirect;
ALTER TABLE t_alias_pending_indirect DELETE WHERE a = -1;
SELECT a, b, c FROM t_alias_pending_indirect;

CREATE TABLE t_alias_pending_subcolumn (a Int32, b Tuple(x Int32)) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_alias_pending_subcolumn VALUES (1, tuple(42)), (2, tuple(101));
SYSTEM STOP MERGES t_alias_pending_subcolumn;
ALTER TABLE t_alias_pending_subcolumn DELETE WHERE b.x = 101 SETTINGS mutations_sync = 0;
ALTER TABLE t_alias_pending_subcolumn MODIFY COLUMN b Tuple(x Int32) ALIAS CAST(tuple(a + 100), 'Tuple(x Int32)'); -- { serverError BAD_ARGUMENTS }
SYSTEM START MERGES t_alias_pending_subcolumn;
ALTER TABLE t_alias_pending_subcolumn DELETE WHERE a = -1;
SELECT a, b.x FROM t_alias_pending_subcolumn;

CREATE TABLE t_alias_pending_dotted (a Int32, b Int32, `b.x` Int32) ENGINE = MergeTree ORDER BY a SETTINGS share_nested_offsets = 0;
INSERT INTO t_alias_pending_dotted VALUES (1, 42, 101), (2, 101, 42);
SYSTEM STOP MERGES t_alias_pending_dotted;
ALTER TABLE t_alias_pending_dotted DELETE WHERE `b.x` = 101 SETTINGS mutations_sync = 0;
ALTER TABLE t_alias_pending_dotted MODIFY COLUMN b Int32 ALIAS a + 100;
SYSTEM START MERGES t_alias_pending_dotted;
ALTER TABLE t_alias_pending_dotted DELETE WHERE a = -1;
SELECT a, b, `b.x` FROM t_alias_pending_dotted;

CREATE TABLE t_alias_pending_dotted_prefix (a Int32, `n.b` Int32) ENGINE = MergeTree ORDER BY a SETTINGS share_nested_offsets = 0;
INSERT INTO t_alias_pending_dotted_prefix VALUES (1, 42), (2, 101);
SYSTEM STOP MERGES t_alias_pending_dotted_prefix;
ALTER TABLE t_alias_pending_dotted_prefix DELETE WHERE `n.b` = 101 SETTINGS mutations_sync = 0;
ALTER TABLE t_alias_pending_dotted_prefix MODIFY COLUMN `n.b` Int32 ALIAS a + 100, ADD COLUMN n Int32; -- { serverError BAD_ARGUMENTS }
SYSTEM START MERGES t_alias_pending_dotted_prefix;
ALTER TABLE t_alias_pending_dotted_prefix DELETE WHERE a = -1;
ALTER TABLE t_alias_pending_dotted_prefix MODIFY COLUMN `n.b` Int64 ALIAS a + 100, ADD COLUMN n Int32;
SELECT a, `n.b`, toTypeName(`n.b`), n FROM t_alias_pending_dotted_prefix;

CREATE TABLE t_alias_pending_dotted_tuple (a Int32, b Int32, `b.x` Tuple(y Int32)) ENGINE = MergeTree ORDER BY a SETTINGS share_nested_offsets = 0;
INSERT INTO t_alias_pending_dotted_tuple VALUES (1, 42, tuple(101)), (2, 101, tuple(42));
SYSTEM STOP MERGES t_alias_pending_dotted_tuple;
ALTER TABLE t_alias_pending_dotted_tuple DELETE WHERE `b.x`.y = 101 SETTINGS mutations_sync = 0;
ALTER TABLE t_alias_pending_dotted_tuple MODIFY COLUMN b Int32 ALIAS a + 100;
SYSTEM START MERGES t_alias_pending_dotted_tuple;
ALTER TABLE t_alias_pending_dotted_tuple DELETE WHERE a = -1;
SELECT a, b, `b.x`.y FROM t_alias_pending_dotted_tuple;

CREATE TABLE t_alias_pending_index_name (a Int32, b Int32, c Int32, INDEX b c TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_alias_pending_index_name VALUES (1, 42, 7);
SYSTEM STOP MERGES t_alias_pending_index_name;
ALTER TABLE t_alias_pending_index_name CLEAR INDEX b SETTINGS mutations_sync = 0, alter_sync = 0;
ALTER TABLE t_alias_pending_index_name MODIFY COLUMN b Int32 ALIAS a + 100;
SYSTEM START MERGES t_alias_pending_index_name;
ALTER TABLE t_alias_pending_index_name DELETE WHERE a = -1;
SELECT a, b, c FROM t_alias_pending_index_name;

CREATE TABLE t_alias_pending_stored (a Int32, b Int32, c Int32 DEFAULT b) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_alias_pending_stored (a, b) VALUES (1, 42), (2, 101);
SYSTEM STOP MERGES t_alias_pending_stored;
ALTER TABLE t_alias_pending_stored DELETE WHERE c = 101 SETTINGS mutations_sync = 0;
ALTER TABLE t_alias_pending_stored MODIFY COLUMN b Int32 ALIAS a + 100;
SYSTEM START MERGES t_alias_pending_stored;
ALTER TABLE t_alias_pending_stored DELETE WHERE a = -1;
SELECT a, b, c FROM t_alias_pending_stored;

CREATE TABLE t_alias_pending_stored_ttl (a Int32, b Int32, d Date, c Int32 DEFAULT b TTL d + INTERVAL 1 DAY) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_alias_pending_stored_ttl (a, b, d) VALUES (1, 42, '2100-01-01'), (2, 101, '2100-01-01');
SYSTEM STOP MERGES t_alias_pending_stored_ttl;
ALTER TABLE t_alias_pending_stored_ttl DELETE WHERE c = 101 SETTINGS mutations_sync = 0;
ALTER TABLE t_alias_pending_stored_ttl MODIFY COLUMN b Int32 ALIAS a + 100; -- { serverError BAD_ARGUMENTS }
SYSTEM START MERGES t_alias_pending_stored_ttl;

CREATE TABLE t_alias_pending_unstored (a Int32, b Int32) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_alias_pending_unstored VALUES (1, 42), (2, 101);
ALTER TABLE t_alias_pending_unstored ADD COLUMN c Int32 DEFAULT b;
SYSTEM STOP MERGES t_alias_pending_unstored;
ALTER TABLE t_alias_pending_unstored DELETE WHERE c = 101 SETTINGS mutations_sync = 0;
ALTER TABLE t_alias_pending_unstored MODIFY COLUMN b Int32 ALIAS a + 100; -- { serverError BAD_ARGUMENTS }
SYSTEM START MERGES t_alias_pending_unstored;
ALTER TABLE t_alias_pending_unstored DELETE WHERE a = -1;
SELECT a, b, c FROM t_alias_pending_unstored;

CREATE TABLE t_alias_pending_materialize (a Int32, b Int32, c Int32 MATERIALIZED b * 2) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_alias_pending_materialize (a, b) VALUES (1, 42);
SYSTEM STOP MERGES t_alias_pending_materialize;
ALTER TABLE t_alias_pending_materialize MATERIALIZE COLUMN c SETTINGS mutations_sync = 0;
ALTER TABLE t_alias_pending_materialize MODIFY COLUMN b Int32 ALIAS a + 100; -- { serverError BAD_ARGUMENTS }
SYSTEM START MERGES t_alias_pending_materialize;

CREATE TABLE t_alias_pending_materialize_default (a Int32, b Int32, c Int32 DEFAULT b) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_alias_pending_materialize_default (a, b) VALUES (1, 42), (2, 101);
SYSTEM STOP MERGES t_alias_pending_materialize_default;
ALTER TABLE t_alias_pending_materialize_default MATERIALIZE COLUMN c SETTINGS mutations_sync = 0;
ALTER TABLE t_alias_pending_materialize_default MODIFY COLUMN b Int32 ALIAS a + 100;
SYSTEM START MERGES t_alias_pending_materialize_default;
ALTER TABLE t_alias_pending_materialize_default DELETE WHERE a = -1;
SELECT a, b, c FROM t_alias_pending_materialize_default ORDER BY a;

CREATE TABLE t_alias_pending_update (a Int32, b Int32, x Int32, m Int32 MATERIALIZED x + b) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_alias_pending_update (a, b, x) VALUES (1, 42, 0);
SYSTEM STOP MERGES t_alias_pending_update;
ALTER TABLE t_alias_pending_update UPDATE x = 1 WHERE 1 SETTINGS mutations_sync = 0, alter_update_mode = 'heavy';
ALTER TABLE t_alias_pending_update MODIFY COLUMN b Int32 ALIAS a + 100; -- { serverError BAD_ARGUMENTS }
SYSTEM START MERGES t_alias_pending_update;
ALTER TABLE t_alias_pending_update DELETE WHERE a = -1;
SELECT a, b, x, m FROM t_alias_pending_update;

CREATE TABLE t_alias_pending_clear (a Int32, b Int32, c Int32 DEFAULT b) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_alias_pending_clear (a, b) VALUES (1, 42), (2, 101);
SYSTEM STOP MERGES t_alias_pending_clear;
ALTER TABLE t_alias_pending_clear CLEAR COLUMN c IN PARTITION tuple() SETTINGS mutations_sync = 0, alter_sync = 0;
ALTER TABLE t_alias_pending_clear DELETE WHERE c = 101 SETTINGS mutations_sync = 0;
ALTER TABLE t_alias_pending_clear MODIFY COLUMN b Int32 ALIAS a + 100; -- { serverError BAD_ARGUMENTS }
SYSTEM START MERGES t_alias_pending_clear;
ALTER TABLE t_alias_pending_clear DELETE WHERE a = -1;
SELECT a, b, c FROM t_alias_pending_clear;

CREATE TABLE t_alias_pending_ttl (a Int32, b Date) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_alias_pending_ttl VALUES (1, '2030-01-01'), (2, '2000-01-01');
ALTER TABLE t_alias_pending_ttl ADD COLUMN c Date DEFAULT b;
ALTER TABLE t_alias_pending_ttl MODIFY TTL c + INTERVAL 1 DAY SETTINGS materialize_ttl_after_modify = 0;
SYSTEM STOP MERGES t_alias_pending_ttl;
ALTER TABLE t_alias_pending_ttl MATERIALIZE TTL SETTINGS mutations_sync = 0;
ALTER TABLE t_alias_pending_ttl MODIFY COLUMN b Date ALIAS if(a = 1, toDate('2000-01-01'), toDate('2030-01-01')); -- { serverError BAD_ARGUMENTS }
SYSTEM START MERGES t_alias_pending_ttl;
ALTER TABLE t_alias_pending_ttl DELETE WHERE a = -1;
SELECT a, b, c FROM t_alias_pending_ttl;

CREATE TABLE t_alias_pending_column_ttl (a Int32, b Date, d Date, c Date DEFAULT b) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_alias_pending_column_ttl (a, b, d) VALUES (1, '2030-01-01', '2000-01-01');
ALTER TABLE t_alias_pending_column_ttl MODIFY COLUMN c Date DEFAULT b TTL d + INTERVAL 1 DAY SETTINGS materialize_ttl_after_modify = 0;
SYSTEM STOP MERGES t_alias_pending_column_ttl;
ALTER TABLE t_alias_pending_column_ttl MATERIALIZE TTL SETTINGS mutations_sync = 0;
ALTER TABLE t_alias_pending_column_ttl MODIFY COLUMN b Date ALIAS toDate('2040-01-01'); -- { serverError BAD_ARGUMENTS }
SYSTEM START MERGES t_alias_pending_column_ttl;

CREATE TABLE t_alias_pending_ttl_materialized (a Int32, b Int32, d Date, x Int32 DEFAULT 7, m Int32 MATERIALIZED x + b) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_alias_pending_ttl_materialized (a, b, d, x) VALUES (1, 42, '2000-01-01', 5);
ALTER TABLE t_alias_pending_ttl_materialized MODIFY COLUMN x Int32 DEFAULT 7 TTL d + INTERVAL 1 DAY SETTINGS materialize_ttl_after_modify = 0;
SYSTEM STOP MERGES t_alias_pending_ttl_materialized;
ALTER TABLE t_alias_pending_ttl_materialized MATERIALIZE TTL SETTINGS mutations_sync = 0;
ALTER TABLE t_alias_pending_ttl_materialized MODIFY COLUMN b Int32 ALIAS a + 100; -- { serverError BAD_ARGUMENTS }
SYSTEM START MERGES t_alias_pending_ttl_materialized;

CREATE TABLE t_alias_pending_nested_clear (a Int32, b Int32, `n.x` Array(Int32) DEFAULT [b], `n.y` Array(Int32) DEFAULT [0]) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_alias_pending_nested_clear (a, b) VALUES (1, 42), (2, 101);
SYSTEM STOP MERGES t_alias_pending_nested_clear;
ALTER TABLE t_alias_pending_nested_clear CLEAR COLUMN n IN PARTITION tuple() SETTINGS mutations_sync = 0, alter_sync = 0;
ALTER TABLE t_alias_pending_nested_clear DELETE WHERE `n.x`[1] = 101 SETTINGS mutations_sync = 0;
ALTER TABLE t_alias_pending_nested_clear MODIFY COLUMN b Int32 ALIAS a + 100; -- { serverError BAD_ARGUMENTS }
SYSTEM START MERGES t_alias_pending_nested_clear;

CREATE TABLE t_alias_pending_lambda (a Int32, b Int32, c Array(Int32) MATERIALIZED arrayMap(b -> b + 1, [1, 2])) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_alias_pending_lambda (a, b) VALUES (1, 42), (2, 101);
SYSTEM STOP MERGES t_alias_pending_lambda;
ALTER TABLE t_alias_pending_lambda MATERIALIZE COLUMN c SETTINGS mutations_sync = 0;
ALTER TABLE t_alias_pending_lambda DELETE WHERE arrayExists(b -> b = a, [2]) SETTINGS mutations_sync = 0;
ALTER TABLE t_alias_pending_lambda MODIFY COLUMN b Int32 ALIAS a + 100;
SYSTEM START MERGES t_alias_pending_lambda;
ALTER TABLE t_alias_pending_lambda DELETE WHERE a = -1;
SELECT a, b, c FROM t_alias_pending_lambda;

CREATE TABLE t_alias_pending_lambda_body (a Int32, b Int32) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_alias_pending_lambda_body VALUES (1, 42), (2, 101);
SYSTEM STOP MERGES t_alias_pending_lambda_body;
ALTER TABLE t_alias_pending_lambda_body DELETE WHERE arrayExists(x -> x = b, [101]) SETTINGS mutations_sync = 0;
ALTER TABLE t_alias_pending_lambda_body MODIFY COLUMN b Int32 ALIAS a + 100; -- { serverError BAD_ARGUMENTS }
SYSTEM START MERGES t_alias_pending_lambda_body;

CREATE TABLE t_alias_pending_lambda_subquery (a Int32, b Int32) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_alias_pending_lambda_subquery VALUES (1, 42), (2, 101);
SYSTEM STOP MERGES t_alias_pending_lambda_subquery;
ALTER TABLE t_alias_pending_lambda_subquery DELETE WHERE arrayExists(b -> a IN (SELECT a FROM t_alias_pending_lambda_subquery WHERE b = 101), [0]) SETTINGS mutations_sync = 0;
ALTER TABLE t_alias_pending_lambda_subquery MODIFY COLUMN b Int32 ALIAS a + 100; -- { serverError BAD_ARGUMENTS }
SYSTEM START MERGES t_alias_pending_lambda_subquery;

CREATE TABLE t_alias_pending_qualified (a Int32, b Int32, c Int32, t_alias_pending_qualified Int32) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_alias_pending_qualified VALUES (1, 42, 0, 0), (2, 101, 0, 0);
SYSTEM STOP MERGES t_alias_pending_qualified;
ALTER TABLE t_alias_pending_qualified UPDATE c = t_alias_pending_qualified.b WHERE 1 SETTINGS mutations_sync = 0, alter_update_mode = 'heavy';
ALTER TABLE t_alias_pending_qualified MODIFY COLUMN b Int32 ALIAS a + 100; -- { serverError BAD_ARGUMENTS }
SYSTEM START MERGES t_alias_pending_qualified;
ALTER TABLE t_alias_pending_qualified DELETE WHERE a = -1;
SYSTEM STOP MERGES t_alias_pending_qualified;
ALTER TABLE t_alias_pending_qualified DELETE WHERE t_alias_pending_qualified.b = 101 SETTINGS mutations_sync = 0;
ALTER TABLE t_alias_pending_qualified MODIFY COLUMN b Int32 ALIAS a + 100; -- { serverError BAD_ARGUMENTS }
SYSTEM START MERGES t_alias_pending_qualified;
ALTER TABLE t_alias_pending_qualified DELETE WHERE a = -1;
ALTER TABLE t_alias_pending_qualified MODIFY COLUMN b Int64 ALIAS a + 100;
SELECT a, b, c FROM t_alias_pending_qualified;

CREATE TABLE t_alias_pending_tuple_field (a Int32, b Int32, tup Tuple(b Int32)) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_alias_pending_tuple_field VALUES (1, 42, tuple(5)), (2, 101, tuple(6));
SYSTEM STOP MERGES t_alias_pending_tuple_field;
ALTER TABLE t_alias_pending_tuple_field DELETE WHERE tup.b = 6 SETTINGS mutations_sync = 0;
ALTER TABLE t_alias_pending_tuple_field MODIFY COLUMN b Int32 ALIAS a + 100;
SYSTEM START MERGES t_alias_pending_tuple_field;
ALTER TABLE t_alias_pending_tuple_field DELETE WHERE a = -1;
SELECT a, b FROM t_alias_pending_tuple_field;

CREATE TABLE t_alias_type_pending_unrelated (a Int32, b Int32) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_alias_type_pending_unrelated VALUES (1, 42), (2, 101);
SYSTEM STOP MERGES t_alias_type_pending_unrelated;
ALTER TABLE t_alias_type_pending_unrelated DELETE WHERE a = 2 SETTINGS mutations_sync = 0;
ALTER TABLE t_alias_type_pending_unrelated MODIFY COLUMN b Int64 ALIAS a + 100; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_alias_type_pending_unrelated MODIFY COLUMN b Int32 ALIAS a + 100;
SYSTEM START MERGES t_alias_type_pending_unrelated;
ALTER TABLE t_alias_type_pending_unrelated DELETE WHERE a = -1;
SELECT a, b, toTypeName(b) FROM t_alias_type_pending_unrelated;

CREATE TABLE t_alias_pending_view (a Int32, b Int32, c Int32) ENGINE = MergeTree ORDER BY a;
CREATE VIEW v_alias_pending_view AS SELECT a FROM t_alias_pending_view WHERE b = 101;
INSERT INTO t_alias_pending_view VALUES (1, 42, 0), (2, 101, 0);
SYSTEM STOP MERGES t_alias_pending_view;
ALTER TABLE t_alias_pending_view UPDATE c = 1 WHERE a IN v_alias_pending_view SETTINGS mutations_sync = 0, alter_update_mode = 'heavy';
ALTER TABLE t_alias_pending_view MODIFY COLUMN b Int32 ALIAS a + 100; -- { serverError BAD_ARGUMENTS }
SYSTEM START MERGES t_alias_pending_view;
ALTER TABLE t_alias_pending_view DELETE WHERE a = -1;
SELECT a, b, c FROM t_alias_pending_view ORDER BY a;
SYSTEM STOP MERGES t_alias_pending_view;
ALTER TABLE t_alias_pending_view DELETE WHERE a IN (SELECT a FROM v_alias_pending_view) SETTINGS mutations_sync = 0;
ALTER TABLE t_alias_pending_view MODIFY COLUMN b Int32 ALIAS a + 100; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_alias_pending_view MODIFY COLUMN IF EXISTS missing Int32 ALIAS a + 100;
SYSTEM START MERGES t_alias_pending_view;
ALTER TABLE t_alias_pending_view DELETE WHERE a = -1;
ALTER TABLE t_alias_pending_view MODIFY COLUMN b Int32 ALIAS a + 100;
SELECT a, b, c FROM t_alias_pending_view ORDER BY a;

CREATE TABLE t_alias_pending_update_ttl (a Int32, b Int32, d Date, c Int32 DEFAULT b) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_alias_pending_update_ttl (a, b, d) VALUES (1, 42, '2100-01-01');
ALTER TABLE t_alias_pending_update_ttl MODIFY COLUMN c Int32 DEFAULT b TTL d + INTERVAL 1 DAY SETTINGS materialize_ttl_after_modify = 0;
SYSTEM STOP MERGES t_alias_pending_update_ttl;
ALTER TABLE t_alias_pending_update_ttl UPDATE d = '2000-01-01' WHERE 1 SETTINGS mutations_sync = 0, alter_update_mode = 'heavy';
ALTER TABLE t_alias_pending_update_ttl MODIFY COLUMN b Int32 ALIAS a + 100; -- { serverError BAD_ARGUMENTS }
SYSTEM START MERGES t_alias_pending_update_ttl;
ALTER TABLE t_alias_pending_update_ttl DELETE WHERE a = -1;
SELECT a, b, d, c FROM t_alias_pending_update_ttl;

CREATE TABLE t_alias_pending_update_no_ttl (a Int32, b Int32, d Date, x Int32, c Int32 DEFAULT b) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_alias_pending_update_no_ttl (a, b, d, x) VALUES (1, 42, '2100-01-01', 0);
ALTER TABLE t_alias_pending_update_no_ttl MODIFY COLUMN c Int32 DEFAULT b TTL d + INTERVAL 1 DAY SETTINGS materialize_ttl_after_modify = 0;
SYSTEM STOP MERGES t_alias_pending_update_no_ttl;
ALTER TABLE t_alias_pending_update_no_ttl UPDATE x = 1 WHERE 1 SETTINGS mutations_sync = 0, alter_update_mode = 'heavy';
ALTER TABLE t_alias_pending_update_no_ttl MODIFY COLUMN b Int32 ALIAS a + 100;
SYSTEM START MERGES t_alias_pending_update_no_ttl;
ALTER TABLE t_alias_pending_update_no_ttl DELETE WHERE a = -1;
SELECT a, b, x, c FROM t_alias_pending_update_no_ttl;

CREATE DICTIONARY d_alias_pending_dict (a UInt64, hit UInt8) PRIMARY KEY a
SOURCE(CLICKHOUSE(QUERY 'SELECT toUInt64(2) AS a, toUInt8(1) AS hit')) LAYOUT(FLAT()) LIFETIME(0);
CREATE TABLE t_alias_pending_dict (a UInt64, b Int32, y UInt8) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_alias_pending_dict VALUES (1, 42, 0), (2, 101, 0), (3, 7, 0);
ALTER TABLE t_alias_pending_dict
    ADD COLUMN c UInt8 ALIAS dictHas({CLICKHOUSE_DATABASE:String} || '.d_alias_pending_dict', a),
    ADD COLUMN m UInt8 MATERIALIZED dictHas({CLICKHOUSE_DATABASE:String} || '.d_alias_pending_dict', a) + y * 0;
ALTER TABLE t_alias_pending_dict MATERIALIZE COLUMN m;
SYSTEM STOP MERGES t_alias_pending_dict;
ALTER TABLE t_alias_pending_dict DELETE WHERE c = 1 SETTINGS mutations_sync = 0;
ALTER TABLE t_alias_pending_dict MODIFY COLUMN b Int32 ALIAS toInt32(a) + 100; -- { serverError BAD_ARGUMENTS }
SYSTEM START MERGES t_alias_pending_dict;
ALTER TABLE t_alias_pending_dict DELETE WHERE a = 0;
SYSTEM STOP MERGES t_alias_pending_dict;
ALTER TABLE t_alias_pending_dict MATERIALIZE COLUMN m SETTINGS mutations_sync = 0;
ALTER TABLE t_alias_pending_dict MODIFY COLUMN b Int32 ALIAS toInt32(a) + 100; -- { serverError BAD_ARGUMENTS }
SYSTEM START MERGES t_alias_pending_dict;
ALTER TABLE t_alias_pending_dict DELETE WHERE a = 0;
SYSTEM STOP MERGES t_alias_pending_dict;
ALTER TABLE t_alias_pending_dict UPDATE y = 1 WHERE a = 3 SETTINGS mutations_sync = 0, alter_update_mode = 'heavy';
ALTER TABLE t_alias_pending_dict MODIFY COLUMN b Int32 ALIAS toInt32(a) + 100; -- { serverError BAD_ARGUMENTS }
SYSTEM START MERGES t_alias_pending_dict;
ALTER TABLE t_alias_pending_dict DELETE WHERE a = 0;
ALTER TABLE t_alias_pending_dict MODIFY COLUMN b Int32 ALIAS toInt32(a) + 100;
SELECT a, b, y, c, m FROM t_alias_pending_dict ORDER BY a;

CREATE TABLE t_alias_pending_dict_recalc (a UInt64, b Int32, y UInt8) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_alias_pending_dict_recalc VALUES (1, 42, 0), (2, 101, 0);
ALTER TABLE t_alias_pending_dict_recalc
    ADD COLUMN c UInt8 ALIAS dictHas({CLICKHOUSE_DATABASE:String} || '.d_alias_pending_dict', a),
    ADD COLUMN m UInt8 MATERIALIZED c + y;
ALTER TABLE t_alias_pending_dict_recalc MATERIALIZE COLUMN m;
SYSTEM STOP MERGES t_alias_pending_dict_recalc;
ALTER TABLE t_alias_pending_dict_recalc UPDATE y = 1 WHERE 1 SETTINGS mutations_sync = 0, alter_update_mode = 'heavy';
ALTER TABLE t_alias_pending_dict_recalc MODIFY COLUMN b Int32 ALIAS toInt32(a) + 100; -- { serverError BAD_ARGUMENTS }
SYSTEM START MERGES t_alias_pending_dict_recalc;
ALTER TABLE t_alias_pending_dict_recalc DELETE WHERE a = 0;
ALTER TABLE t_alias_pending_dict_recalc MODIFY COLUMN b Int32 ALIAS toInt32(a) + 100;
SELECT a, b, m FROM t_alias_pending_dict_recalc ORDER BY a;

CREATE TABLE t_alias_projection_lambda (a Int32, b Int32, c Array(Int32) DEFAULT arrayMap(b -> b + a, [1]), PROJECTION p (SELECT a, c ORDER BY c)) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_alias_projection_lambda (a, b) VALUES (1, 10);
ALTER TABLE t_alias_projection_lambda MODIFY COLUMN b Int64 ALIAS a + 100;
SELECT a, b, toTypeName(b), c FROM t_alias_projection_lambda;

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
DROP TABLE t_alias_projection_default;
DROP TABLE t_alias_index;
DROP TABLE t_alias_implicit_index;
DROP TABLE t_alias_then_default;
DROP TABLE t_alias_then_ephemeral;
DROP TABLE t_alias_then_stored;
DROP TABLE t_alias_then_comment;
DROP TABLE t_alias_pending_mutation;
DROP TABLE t_alias_pending_indirect;
DROP TABLE t_alias_pending_subcolumn;
DROP TABLE t_alias_pending_dotted;
DROP TABLE t_alias_pending_dotted_prefix;
DROP TABLE t_alias_pending_dotted_tuple;
DROP TABLE t_alias_pending_index_name;
DROP TABLE t_alias_pending_stored;
DROP TABLE t_alias_pending_stored_ttl;
DROP TABLE t_alias_pending_unstored;
DROP TABLE t_alias_pending_materialize;
DROP TABLE t_alias_pending_materialize_default;
DROP TABLE t_alias_pending_update;
DROP TABLE t_alias_pending_clear;
DROP TABLE t_alias_pending_ttl;
DROP TABLE t_alias_pending_column_ttl;
DROP TABLE t_alias_pending_ttl_materialized;
DROP TABLE t_alias_pending_nested_clear;
DROP TABLE t_alias_then_nested_group;
DROP TABLE t_alias_pending_lambda;
DROP TABLE t_alias_pending_lambda_body;
DROP TABLE t_alias_pending_lambda_subquery;
DROP TABLE t_alias_pending_qualified;
DROP TABLE t_alias_pending_tuple_field;
DROP TABLE t_alias_projection_lambda;
DROP TABLE t_alias_type_pending_unrelated;
DROP VIEW v_alias_pending_view;
DROP TABLE t_alias_pending_view;
DROP TABLE t_alias_pending_update_ttl;
DROP TABLE t_alias_pending_update_no_ttl;
DROP TABLE t_alias_pending_dict;
DROP TABLE t_alias_pending_dict_recalc;
DROP DICTIONARY d_alias_pending_dict;
