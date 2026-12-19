-- { echo }
-- A DEFAULT expression reads a subcolumn that the column's type in an old part does not have.
-- Random settings limits: force_primary_key_reverse_order=(0, 0)

DROP TABLE IF EXISTS t_pending_compact;
DROP TABLE IF EXISTS t_pending_wide;
DROP TABLE IF EXISTS t_metadata_only;
DROP TABLE IF EXISTS t_null;
DROP TABLE IF EXISTS t_variant;
DROP TABLE IF EXISTS t_marker;
DROP TABLE IF EXISTS t_on_fly;
DROP TABLE IF EXISTS t_on_fly_rename;
DROP TABLE IF EXISTS t_shadow_on_fly;
DROP TABLE IF EXISTS t_key_plain;
DROP TABLE IF EXISTS t_key;
DROP TABLE IF EXISTS t_key_patch;
DROP TABLE IF EXISTS t_key_subcolumn;
DROP TABLE IF EXISTS t_key_dependency;

-- A Tuple element added by a MODIFY COLUMN whose mutation has not run yet.
CREATE TABLE t_pending_compact (a UInt64, tp Tuple(p UInt64)) ENGINE = MergeTree ORDER BY a SETTINGS min_bytes_for_wide_part = 10000000000;
CREATE TABLE t_pending_wide (a UInt64, tp Tuple(p UInt64)) ENGINE = MergeTree ORDER BY a SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_pending_compact VALUES (1, (4)), (2, (5));
INSERT INTO t_pending_wide VALUES (1, (4)), (2, (5));
SYSTEM STOP MERGES t_pending_compact;
SYSTEM STOP MERGES t_pending_wide;
ALTER TABLE t_pending_compact MODIFY COLUMN tp Tuple(p UInt64, r UInt64) SETTINGS mutations_sync = 0, alter_sync = 0;
ALTER TABLE t_pending_wide MODIFY COLUMN tp Tuple(p UInt64, r UInt64) SETTINGS mutations_sync = 0, alter_sync = 0;
ALTER TABLE t_pending_compact ADD COLUMN e UInt64 DEFAULT tp.r + 10;
ALTER TABLE t_pending_wide ADD COLUMN e UInt64 DEFAULT tp.r + 10;
SELECT DISTINCT table, part_type FROM system.parts WHERE database = currentDatabase() AND table LIKE 't_pending_%' AND active ORDER BY table;
SELECT DISTINCT table, type FROM system.parts_columns WHERE database = currentDatabase() AND table LIKE 't_pending_%' AND column = 'tp' AND active ORDER BY table;

SELECT a, tp.r FROM t_pending_compact ORDER BY a;
SELECT a, e FROM t_pending_compact ORDER BY a;
SELECT a, tp.r, e FROM t_pending_compact ORDER BY a;
SELECT a FROM t_pending_compact PREWHERE e = 10 ORDER BY a;
SELECT a, e FROM t_pending_compact PREWHERE tp.p = 4 ORDER BY a;
SELECT a, e FROM t_pending_compact WHERE e = 10 ORDER BY a;
SELECT a, e FROM t_pending_compact ORDER BY tp.p DESC LIMIT 1 SETTINGS query_plan_optimize_lazy_materialization = 1;

SELECT a, tp.r FROM t_pending_wide ORDER BY a;
SELECT a, e FROM t_pending_wide ORDER BY a;
SELECT a, tp.r, e FROM t_pending_wide ORDER BY a;
SELECT a FROM t_pending_wide PREWHERE e = 10 ORDER BY a;
SELECT a, e FROM t_pending_wide PREWHERE tp.p = 4 ORDER BY a;
SELECT a, e FROM t_pending_wide PREWHERE toString(tp) != '' ORDER BY a;
SELECT a, e FROM t_pending_wide WHERE e = 10 ORDER BY a;
SELECT a, e FROM t_pending_wide ORDER BY tp.p DESC LIMIT 1 SETTINGS query_plan_optimize_lazy_materialization = 1;

-- With allow_metadata_only_named_tuple_alter old parts keep the old type until they are merged.
CREATE TABLE t_metadata_only (a UInt64, tp Tuple(p UInt64)) ENGINE = MergeTree ORDER BY a;
SYSTEM STOP MERGES t_metadata_only;
INSERT INTO t_metadata_only VALUES (1, (4));
INSERT INTO t_metadata_only VALUES (2, (5));
ALTER TABLE t_metadata_only MODIFY COLUMN tp Tuple(p UInt64, r UInt64) SETTINGS allow_metadata_only_named_tuple_alter = 1;
ALTER TABLE t_metadata_only ADD COLUMN e UInt64 DEFAULT tp.r + 10;
SELECT type, count() FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_metadata_only' AND column = 'tp' AND active GROUP BY type;
SELECT a, e FROM t_metadata_only ORDER BY a;
SYSTEM START MERGES t_metadata_only;
OPTIMIZE TABLE t_metadata_only FINAL;
SELECT a, e FROM t_metadata_only ORDER BY a;
SELECT type, count() FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_metadata_only' AND column = 'tp' AND active GROUP BY type;

-- The null map of a column that becomes Nullable.
CREATE TABLE t_null (a UInt64, x UInt64) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_null VALUES (1, 5);
SYSTEM STOP MERGES t_null;
ALTER TABLE t_null MODIFY COLUMN x Nullable(UInt64) SETTINGS mutations_sync = 0, alter_sync = 0;
ALTER TABLE t_null ADD COLUMN d UInt8 DEFAULT x.null;
SELECT type FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_null' AND column = 'x' AND active;
SELECT a, x, d FROM t_null;

-- A Variant that gains an alternative.
CREATE TABLE t_variant (a UInt64, v Variant(UInt64)) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_variant VALUES (1, 5);
SYSTEM STOP MERGES t_variant;
ALTER TABLE t_variant MODIFY COLUMN v Variant(UInt64, String) SETTINGS mutations_sync = 0, alter_sync = 0;
ALTER TABLE t_variant ADD COLUMN d UInt8 DEFAULT isNull(v.String);
SELECT type FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_variant' AND column = 'v' AND active;
SELECT a, v, d FROM t_variant;

-- A column that the part does not hold (skip_empty_columns_on_insert), with the old type in its marker.
CREATE TABLE t_marker (c0 UInt64, x Nullable(Tuple(a UInt64))) ENGINE = MergeTree ORDER BY c0
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns', enable_block_number_column = 0, enable_block_offset_column = 0;
SYSTEM STOP MERGES t_marker;
INSERT INTO t_marker VALUES (1, NULL), (2, NULL);
ALTER TABLE t_marker MODIFY COLUMN x Nullable(Tuple(a UInt64, b UInt64)) SETTINGS mutations_sync = 0, alter_sync = 0;
ALTER TABLE t_marker ADD COLUMN z UInt64 DEFAULT ifNull(x.b, 7) + 1;
SELECT count() FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_marker' AND column = 'x' AND active;
SELECT c0, z FROM t_marker ORDER BY c0;

-- With apply_mutations_on_fly a pending UPDATE of x leaves x in its type in the part while the default is evaluated; that keeps its error.
CREATE TABLE t_on_fly (id UInt8, x UInt8) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_on_fly VALUES (1, 5);
SYSTEM STOP MERGES t_on_fly;
ALTER TABLE t_on_fly UPDATE x = 0 WHERE 1 SETTINGS mutations_sync = 0;
ALTER TABLE t_on_fly MODIFY COLUMN x Nullable(UInt8) SETTINGS mutations_sync = 0, alter_sync = 0;
ALTER TABLE t_on_fly ADD COLUMN d UInt8 DEFAULT x.null;
SELECT type FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_on_fly' AND column = 'x' AND active;
SELECT count() > 0 FROM system.mutations WHERE database = currentDatabase() AND table = 't_on_fly' AND NOT is_done;
SELECT id, x, d FROM t_on_fly ORDER BY id SETTINGS apply_mutations_on_fly = 1, optimize_functions_to_subcolumns = 1; -- { serverError NOT_FOUND_COLUMN_IN_BLOCK }
SELECT id, x, d FROM t_on_fly ORDER BY id SETTINGS apply_mutations_on_fly = 1, optimize_functions_to_subcolumns = 0; -- { serverError NOT_FOUND_COLUMN_IN_BLOCK }

-- The same with a renamed Tuple element: the part's data has the structure of the new type.
CREATE TABLE t_on_fly_rename (id UInt8, x Tuple(a UInt8)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_on_fly_rename VALUES (1, tuple(1));
SYSTEM STOP MERGES t_on_fly_rename;
ALTER TABLE t_on_fly_rename UPDATE x = tuple(5) WHERE 1 SETTINGS mutations_sync = 0;
ALTER TABLE t_on_fly_rename MODIFY COLUMN x Tuple(b UInt8) SETTINGS mutations_sync = 0, alter_sync = 0;
ALTER TABLE t_on_fly_rename ADD COLUMN d UInt8 DEFAULT x.b + 10;
SELECT type FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_on_fly_rename' AND column = 'x' AND active;
SELECT count() > 0 FROM system.mutations WHERE database = currentDatabase() AND table = 't_on_fly_rename' AND NOT is_done;
SELECT id, x, d FROM t_on_fly_rename ORDER BY id SETTINGS apply_mutations_on_fly = 1; -- { serverError NOT_FOUND_COLUMN_IN_BLOCK }
SELECT id, x, d FROM t_on_fly_rename ORDER BY id SETTINGS apply_mutations_on_fly = 0;

-- A column named `a.x` that a pending on-fly UPDATE overwrites (with its own value), next to a `JSON` column `a` with the path `x`.
CREATE TABLE t_shadow_on_fly (id UInt8, `a.x` UInt8, a JSON(x UInt8), y UInt8) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_shadow_on_fly VALUES (1, 5, '{"x":7}', 0);
SYSTEM STOP MERGES t_shadow_on_fly;
ALTER TABLE t_shadow_on_fly UPDATE `a.x` = 5 WHERE 1 SETTINGS mutations_sync = 0;
ALTER TABLE t_shadow_on_fly MODIFY COLUMN y Nullable(UInt8) SETTINGS mutations_sync = 0, alter_sync = 0;
ALTER TABLE t_shadow_on_fly ADD COLUMN d UInt8 DEFAULT `a.x` + 10;
SELECT id, `a.x`, d FROM t_shadow_on_fly SETTINGS apply_mutations_on_fly = 1;

-- A sorting-key column that the part does not hold.
CREATE TABLE t_key_plain (id UInt64, tp Tuple(p UInt64), v String) ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 0, enable_block_offset_column = 0;
INSERT INTO t_key_plain VALUES (1, (4), 'foo');
SYSTEM STOP MERGES t_key_plain;
ALTER TABLE t_key_plain MODIFY COLUMN tp Tuple(p UInt64, r UInt64) SETTINGS allow_metadata_only_named_tuple_alter = 1;
ALTER TABLE t_key_plain ADD COLUMN e UInt64, MODIFY ORDER BY (id, e);
ALTER TABLE t_key_plain MODIFY COLUMN e UInt64 DEFAULT tp.r + 10;
SELECT id, e, v FROM t_key_plain;
SYSTEM START MERGES t_key_plain;
OPTIMIZE TABLE t_key_plain FINAL;
SELECT id, e, v FROM t_key_plain;

-- With lightweight updates a sorting-key column's DEFAULT keeps its error: patch parts match keys evaluated before conversions.
CREATE TABLE t_key (id UInt64, tp Tuple(p UInt64), v String) ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v2';
INSERT INTO t_key VALUES (1, (4), 'foo');
SYSTEM STOP MERGES t_key;
ALTER TABLE t_key MODIFY COLUMN tp Tuple(p UInt64, r UInt64) SETTINGS allow_metadata_only_named_tuple_alter = 1;
ALTER TABLE t_key ADD COLUMN e UInt64, MODIFY ORDER BY (id, e);
ALTER TABLE t_key MODIFY COLUMN e UInt64 DEFAULT tp.r + 10;
ALTER TABLE t_key ADD COLUMN f UInt64 DEFAULT tp.r + 20;
SELECT id, f, v FROM t_key;
SELECT id, e FROM t_key; -- { serverError NOT_FOUND_COLUMN_IN_BLOCK }
UPDATE t_key SET v = 'bar' WHERE id = 1 SETTINGS enable_lightweight_update = 1; -- { serverError NOT_FOUND_COLUMN_IN_BLOCK }
SELECT id, f, v FROM t_key SETTINGS apply_patch_parts = 1;

-- A patch part is still applied when the sorting-key DEFAULT reads a subcolumn that the part has.
CREATE TABLE t_key_patch (id UInt64, tp Tuple(p UInt64), v String) ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v2';
INSERT INTO t_key_patch VALUES (1, (4), 'foo'), (2, (5), 'foo');
SYSTEM STOP MERGES t_key_patch;
ALTER TABLE t_key_patch MODIFY COLUMN tp Tuple(p UInt64, r UInt64) SETTINGS allow_metadata_only_named_tuple_alter = 1;
ALTER TABLE t_key_patch ADD COLUMN e UInt64, MODIFY ORDER BY (id, e);
ALTER TABLE t_key_patch MODIFY COLUMN e UInt64 DEFAULT tp.p + 10;
UPDATE t_key_patch SET v = 'bar' WHERE id = 1 SETTINGS enable_lightweight_update = 1;
SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 't_key_patch' AND active AND name LIKE 'patch-%';
SELECT id, e, v FROM t_key_patch ORDER BY id SETTINGS apply_patch_parts = 1;

-- The same when the sorting key reads a subcolumn of that column.
CREATE TABLE t_key_subcolumn (id UInt64, tp Tuple(p UInt64), v String) ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v2';
INSERT INTO t_key_subcolumn VALUES (1, (4), 'foo');
SYSTEM STOP MERGES t_key_subcolumn;
ALTER TABLE t_key_subcolumn MODIFY COLUMN tp Tuple(p UInt64, r UInt64) SETTINGS allow_metadata_only_named_tuple_alter = 1;
ALTER TABLE t_key_subcolumn ADD COLUMN e Tuple(k UInt64), MODIFY ORDER BY (id, e.k);
ALTER TABLE t_key_subcolumn MODIFY COLUMN e Tuple(k UInt64) DEFAULT tuple(tp.r + 10);
SELECT id, e FROM t_key_subcolumn; -- { serverError NOT_FOUND_COLUMN_IN_BLOCK }
UPDATE t_key_subcolumn SET v = 'bar' WHERE id = 1 SETTINGS enable_lightweight_update = 1; -- { serverError NOT_FOUND_COLUMN_IN_BLOCK }
SELECT id, v FROM t_key_subcolumn SETTINGS apply_patch_parts = 1;

-- The same when the sorting key reads a column whose DEFAULT reads the subcolumn, and an earlier PREWHERE step evaluates that column.
CREATE TABLE t_key_dependency (id UInt64, tp Tuple(p UInt64), v String) ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v2';
INSERT INTO t_key_dependency VALUES (1, (4), 'foo');
SYSTEM STOP MERGES t_key_dependency;
ALTER TABLE t_key_dependency MODIFY COLUMN tp Tuple(p UInt64, r UInt64) SETTINGS allow_metadata_only_named_tuple_alter = 1;
ALTER TABLE t_key_dependency ADD COLUMN f UInt64 DEFAULT tp.r + 10;
ALTER TABLE t_key_dependency ADD COLUMN e UInt64, MODIFY ORDER BY (id, e);
ALTER TABLE t_key_dependency MODIFY COLUMN e UInt64 DEFAULT f;
UPDATE t_key_dependency SET v = 'bar' WHERE f = 10 SETTINGS enable_lightweight_update = 1, optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1; -- { serverError NOT_FOUND_COLUMN_IN_BLOCK }
SELECT id, v FROM t_key_dependency SETTINGS apply_patch_parts = 1;

DROP TABLE t_pending_compact;
DROP TABLE t_pending_wide;
DROP TABLE t_metadata_only;
DROP TABLE t_null;
DROP TABLE t_variant;
DROP TABLE t_marker;
DROP TABLE t_on_fly;
DROP TABLE t_on_fly_rename;
DROP TABLE t_shadow_on_fly;
DROP TABLE t_key_plain;
DROP TABLE t_key;
DROP TABLE t_key_patch;
DROP TABLE t_key_subcolumn;
DROP TABLE t_key_dependency;

-- A part whose `a.x` lacks `y`, next to a `JSON` column `a` with the typed path `x.y` (the full `ATTACH` emulates an older version).
SET allow_deprecated_database_ordinary = 1;
SET send_logs_level = 'error'; -- The full `ATTACH` logs a warning
DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Ordinary;
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t (id UInt64, `a.x` Tuple(z UInt64), a JSON(x.y UInt64)) ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO {CLICKHOUSE_DATABASE_1:Identifier}.t VALUES (1, tuple(1), '{"x":{"y":7}}');
DETACH TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t;
ATTACH TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t (id UInt64, `a.x` Tuple(z UInt64, y UInt64), a JSON(x.y UInt64), d UInt64 DEFAULT `a.x.y` + 10) ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
SELECT d FROM {CLICKHOUSE_DATABASE_1:Identifier}.t;
SELECT toJSONString(a), d FROM {CLICKHOUSE_DATABASE_1:Identifier}.t;
SELECT `a.x`, d FROM {CLICKHOUSE_DATABASE_1:Identifier}.t;
OPTIMIZE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t FINAL;
SELECT toJSONString(a), `a.x`, d FROM {CLICKHOUSE_DATABASE_1:Identifier}.t;
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
