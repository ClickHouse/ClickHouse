-- A merge reconciles the `DEFAULT` of a missing `Nested` subcolumn with the shared offsets of the part.
-- The stored values of a `MATERIALIZED` column computed from it are kept as they are: they already agree
-- with the shared offsets, and nothing proves that the current expression produced them.
-- https://github.com/ClickHouse/ClickHouse/issues/86123

SET optimize_functions_to_subcolumns = 0;

SELECT '-- a stored array of the same Nested: horizontal merge';
DROP TABLE IF EXISTS t_keep_stored_array;
CREATE TABLE t_keep_stored_array (id UInt32, obj JSON, `n.a` Array(UInt32))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, max_bytes_to_merge_at_max_space_in_pool = 1, enable_vertical_merge_algorithm = 0;
INSERT INTO t_keep_stored_array VALUES (1, '{"x":1}', [10, 20]), (2, '{"x":2}', [30, 40]);
ALTER TABLE t_keep_stored_array ADD COLUMN `n.b` Array(String) DEFAULT ['x'];
ALTER TABLE t_keep_stored_array ADD COLUMN `n.c` Array(String) MATERIALIZED arrayConcat(`n.b`, ['z']);
ALTER TABLE t_keep_stored_array MATERIALIZE COLUMN `n.c` SETTINGS mutations_sync = 2;
ALTER TABLE t_keep_stored_array ADD PROJECTION p (SELECT id, `n.b`, `n.c` ORDER BY id);
ALTER TABLE t_keep_stored_array MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;
SELECT id, `n.a`, `n.b`, `n.c` FROM t_keep_stored_array ORDER BY id;
OPTIMIZE TABLE t_keep_stored_array FINAL;
SELECT id, `n.a`, `n.b`, `n.c` FROM t_keep_stored_array ORDER BY id SETTINGS optimize_use_projections = 0;
CHECK TABLE t_keep_stored_array SETTINGS check_query_single_value_result = 1;
DROP TABLE t_keep_stored_array;

SELECT '-- an expression replaced by MODIFY COLUMN: horizontal merge';
DROP TABLE IF EXISTS t_keep_stored_modified;
CREATE TABLE t_keep_stored_modified (id UInt32, obj JSON, s UInt64 MATERIALIZED 100, `n.a` Array(UInt32))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, max_bytes_to_merge_at_max_space_in_pool = 1, enable_vertical_merge_algorithm = 0;
INSERT INTO t_keep_stored_modified (id, obj, `n.a`) VALUES (1, '{"x":1}', [10, 20]), (2, '{"x":2}', [30]);
ALTER TABLE t_keep_stored_modified ADD COLUMN `n.b` Array(String) DEFAULT ['x'];
ALTER TABLE t_keep_stored_modified MODIFY COLUMN s UInt64 MATERIALIZED length(`n.b`);
OPTIMIZE TABLE t_keep_stored_modified FINAL;
SELECT id, s, `n.a`, `n.b` FROM t_keep_stored_modified ORDER BY id;
DROP TABLE t_keep_stored_modified;

SELECT '-- a stored array of the same Nested: vertical merge';
DROP TABLE IF EXISTS t_keep_stored_array;
CREATE TABLE t_keep_stored_array (id UInt32, obj JSON, `n.a` Array(UInt32))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, max_bytes_to_merge_at_max_space_in_pool = 1, enable_vertical_merge_algorithm = 1, vertical_merge_algorithm_min_rows_to_activate = 0, vertical_merge_algorithm_min_columns_to_activate = 0;
INSERT INTO t_keep_stored_array VALUES (1, '{"x":1}', [10, 20]), (2, '{"x":2}', [30, 40]);
ALTER TABLE t_keep_stored_array ADD COLUMN `n.b` Array(String) DEFAULT ['x'];
ALTER TABLE t_keep_stored_array ADD COLUMN `n.c` Array(String) MATERIALIZED arrayConcat(`n.b`, ['z']);
ALTER TABLE t_keep_stored_array MATERIALIZE COLUMN `n.c` SETTINGS mutations_sync = 2;
ALTER TABLE t_keep_stored_array ADD PROJECTION p (SELECT id, `n.b`, `n.c` ORDER BY id);
ALTER TABLE t_keep_stored_array MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;
SELECT id, `n.a`, `n.b`, `n.c` FROM t_keep_stored_array ORDER BY id;
OPTIMIZE TABLE t_keep_stored_array FINAL;
SELECT id, `n.a`, `n.b`, `n.c` FROM t_keep_stored_array ORDER BY id SETTINGS optimize_use_projections = 0;
CHECK TABLE t_keep_stored_array SETTINGS check_query_single_value_result = 1;
DROP TABLE t_keep_stored_array;

SELECT '-- an expression replaced by MODIFY COLUMN: vertical merge';
DROP TABLE IF EXISTS t_keep_stored_modified;
CREATE TABLE t_keep_stored_modified (id UInt32, obj JSON, s UInt64 MATERIALIZED 100, `n.a` Array(UInt32))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, max_bytes_to_merge_at_max_space_in_pool = 1, enable_vertical_merge_algorithm = 1, vertical_merge_algorithm_min_rows_to_activate = 0, vertical_merge_algorithm_min_columns_to_activate = 0;
INSERT INTO t_keep_stored_modified (id, obj, `n.a`) VALUES (1, '{"x":1}', [10, 20]), (2, '{"x":2}', [30]);
ALTER TABLE t_keep_stored_modified ADD COLUMN `n.b` Array(String) DEFAULT ['x'];
ALTER TABLE t_keep_stored_modified MODIFY COLUMN s UInt64 MATERIALIZED length(`n.b`);
OPTIMIZE TABLE t_keep_stored_modified FINAL;
SELECT id, s, `n.a`, `n.b` FROM t_keep_stored_modified ORDER BY id;
DROP TABLE t_keep_stored_modified;

SELECT '-- a stored array of the same Nested: mutation that rewrites the whole part';
DROP TABLE IF EXISTS t_keep_stored_array;
CREATE TABLE t_keep_stored_array (id UInt32, obj JSON, `n.a` Array(UInt32))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, max_bytes_to_merge_at_max_space_in_pool = 1, enable_vertical_merge_algorithm = 0;
INSERT INTO t_keep_stored_array VALUES (1, '{"x":1}', [10, 20]), (2, '{"x":2}', [30, 40]);
ALTER TABLE t_keep_stored_array ADD COLUMN `n.b` Array(String) DEFAULT ['x'];
ALTER TABLE t_keep_stored_array ADD COLUMN `n.c` Array(String) MATERIALIZED arrayConcat(`n.b`, ['z']);
ALTER TABLE t_keep_stored_array MATERIALIZE COLUMN `n.c` SETTINGS mutations_sync = 2;
ALTER TABLE t_keep_stored_array ADD PROJECTION p (SELECT id, `n.b`, `n.c` ORDER BY id);
ALTER TABLE t_keep_stored_array MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;
SELECT id, `n.a`, `n.b`, `n.c` FROM t_keep_stored_array ORDER BY id;
ALTER TABLE t_keep_stored_array UPDATE obj = '{"x":3}' WHERE 1 SETTINGS mutations_sync = 2;
SELECT id, `n.a`, `n.b`, `n.c` FROM t_keep_stored_array ORDER BY id SETTINGS optimize_use_projections = 0;
CHECK TABLE t_keep_stored_array SETTINGS check_query_single_value_result = 1;
DROP TABLE t_keep_stored_array;

SELECT '-- an expression replaced by MODIFY COLUMN: mutation that rewrites the whole part';
DROP TABLE IF EXISTS t_keep_stored_modified;
CREATE TABLE t_keep_stored_modified (id UInt32, obj JSON, s UInt64 MATERIALIZED 100, `n.a` Array(UInt32))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, max_bytes_to_merge_at_max_space_in_pool = 1, enable_vertical_merge_algorithm = 0;
INSERT INTO t_keep_stored_modified (id, obj, `n.a`) VALUES (1, '{"x":1}', [10, 20]), (2, '{"x":2}', [30]);
ALTER TABLE t_keep_stored_modified ADD COLUMN `n.b` Array(String) DEFAULT ['x'];
ALTER TABLE t_keep_stored_modified MODIFY COLUMN s UInt64 MATERIALIZED length(`n.b`);
ALTER TABLE t_keep_stored_modified UPDATE obj = '{"x":3}' WHERE 1 SETTINGS mutations_sync = 2;
SELECT id, s, `n.a`, `n.b` FROM t_keep_stored_modified ORDER BY id;
DROP TABLE t_keep_stored_modified;
