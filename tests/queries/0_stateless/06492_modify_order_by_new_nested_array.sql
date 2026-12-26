-- https://github.com/ClickHouse/ClickHouse/issues/122994
-- An array added to a `Nested` structure takes the sizes of an array of the structure that the old parts store,
-- so the old parts are not sorted by it.

-- Disable force_primary_key_reverse_order: MODIFY ORDER BY cannot change the direction of a kept key column.
SET force_primary_key_reverse_order = 0;

DROP TABLE IF EXISTS t_arrays;
DROP TABLE IF EXISTS t_alias;
DROP TABLE IF EXISTS t_mutation;
DROP TABLE IF EXISTS t_map;
DROP TABLE IF EXISTS t_dropped;
DROP TABLE IF EXISTS t_no_stored_array;
DROP TABLE IF EXISTS t_independent;

SELECT 'an existing array in the structure';
CREATE TABLE t_arrays (a UInt32, `n.a` Array(UInt32), x UInt32, `d.a.c` Array(UInt32), `l.a` Array(Array(UInt32)), `n.l` Array(UInt32) ALIAS range(x))
ENGINE = MergeTree ORDER BY a;
-- Another replica can have parts, so the columns of the table decide even without parts here.
ALTER TABLE t_arrays ADD COLUMN `n.b` Array(UInt32), MODIFY ORDER BY (a, n.b); -- { serverError BAD_ARGUMENTS }
INSERT INTO t_arrays VALUES (1, [1, 2, 3], 1, [1, 2, 3], [[1], [2], [3]]), (1, [1], 2, [1], [[1]]), (1, [], 3, [], []);

ALTER TABLE t_arrays ADD COLUMN `n.b` Array(UInt32), MODIFY ORDER BY (a, n.b); -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_arrays ADD COLUMN `n.b` Array(UInt32) AFTER x, MODIFY ORDER BY (a, length(n.b)); -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_arrays ADD COLUMN `n.b` Array(UInt32), MODIFY ORDER BY (a, n.b.size0); -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_arrays ADD COLUMN `d.b` Array(UInt32), MODIFY ORDER BY (a, d.b); -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_arrays ADD COLUMN `l.b` Array(Array(UInt32)), MODIFY ORDER BY (a, l.b); -- { serverError BAD_ARGUMENTS }

-- A column that was always an `ALIAS` is not stored in the parts either.
ALTER TABLE t_arrays MODIFY COLUMN `n.l` REMOVE ALIAS, MODIFY ORDER BY (a, n.l); -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_arrays DROP COLUMN `n.l`, ADD COLUMN `n.l` Array(UInt32), MODIFY ORDER BY (a, n.l); -- { serverError BAD_ARGUMENTS }

-- The parts keep the array until the mutation.
ALTER TABLE t_arrays DROP COLUMN `n.a`, ADD COLUMN `n.b` Array(UInt32), MODIFY ORDER BY (a, n.b); -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_arrays MODIFY COLUMN `n.a` String, ADD COLUMN `n.b` Array(UInt32), MODIFY ORDER BY (a, n.b); -- { serverError BAD_ARGUMENTS }

-- A `Map` shares its sizes with the arrays of the structure.
ALTER TABLE t_arrays MODIFY COLUMN `n.a` String, ADD COLUMN `n.b` Map(UInt32, UInt32), MODIFY ORDER BY (a, n.b.size0); -- { serverError BAD_ARGUMENTS }

-- Without the key it can be added, and a column that is not an array can be in the key.
ALTER TABLE t_arrays ADD COLUMN `n.b` Array(UInt32), ADD COLUMN `n.s` String, MODIFY ORDER BY (a, n.s);
SELECT sorting_key FROM system.tables WHERE database = currentDatabase() AND name = 't_arrays';
SELECT n.b FROM t_arrays ORDER BY x;

SELECT 'an array that only the parts store';
CREATE TABLE t_alias (a UInt32, `n.a` Array(UInt32), x UInt32) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_alias VALUES (1, [1, 2, 3], 1), (1, [1], 2), (1, [], 3);
SYSTEM STOP MERGES t_alias;
ALTER TABLE t_alias MODIFY COLUMN `n.a` Array(UInt32) ALIAS range(x) SETTINGS alter_sync = 0, mutations_sync = 0;
ALTER TABLE t_alias ADD COLUMN `n.b` Array(UInt32), MODIFY ORDER BY (a, n.b); -- { serverError BAD_ARGUMENTS }
-- A merge writes a part without the array.
SYSTEM START MERGES t_alias;
OPTIMIZE TABLE t_alias FINAL;
ALTER TABLE t_alias ADD COLUMN `n.b` Array(UInt32), MODIFY ORDER BY (a, n.b);
SELECT sorting_key FROM system.tables WHERE database = currentDatabase() AND name = 't_alias';
SELECT n.b FROM t_alias ORDER BY a, n.b;

CREATE TABLE t_mutation (a UInt32, `n.a` Array(UInt32)) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_mutation VALUES (1, [1, 2, 3]), (1, [1]), (1, []);
SYSTEM STOP MERGES t_mutation;
ALTER TABLE t_mutation MODIFY COLUMN `n.a` String SETTINGS alter_sync = 0, mutations_sync = 0;
ALTER TABLE t_mutation ADD COLUMN `n.b` Array(UInt32), MODIFY ORDER BY (a, n.b); -- { serverError BAD_ARGUMENTS }

CREATE TABLE t_map (a UInt32, `n.a` Map(UInt32, UInt32)) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_map VALUES (1, {1:1, 2:2, 3:3}), (1, {1:1}), (1, {});
ALTER TABLE t_map MODIFY COLUMN `n.a` String, ADD COLUMN `n.b` Array(UInt32), MODIFY ORDER BY (a, n.b); -- { serverError BAD_ARGUMENTS }
SYSTEM STOP MERGES t_map;
ALTER TABLE t_map MODIFY COLUMN `n.a` String SETTINGS alter_sync = 0, mutations_sync = 0;
ALTER TABLE t_map ADD COLUMN `n.b` Array(UInt32), MODIFY ORDER BY (a, n.b); -- { serverError BAD_ARGUMENTS }

SELECT 'a column that was dropped before';
CREATE TABLE t_dropped (a UInt32, c Array(UInt32), `n.b` Array(UInt32)) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_dropped VALUES (1, [1, 2, 3], [1, 2, 3]), (1, [1], [1]), (1, [], []);
SYSTEM STOP MERGES t_dropped;
ALTER TABLE t_dropped DROP COLUMN c, DROP COLUMN `n.b` SETTINGS alter_sync = 0, mutations_sync = 0;
-- The parts still store the old columns, but they are not read.
ALTER TABLE t_dropped ADD COLUMN c Array(UInt32), ADD COLUMN `n.b` Array(UInt32), MODIFY ORDER BY (a, c, n.b);
SELECT sorting_key FROM system.tables WHERE database = currentDatabase() AND name = 't_dropped';
SELECT c, n.b FROM t_dropped ORDER BY a, c, n.b;

SELECT 'no existing array in the structure';
CREATE TABLE t_no_stored_array (a UInt32, `n.s` String, `n.l` Array(UInt32) ALIAS range(a)) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_no_stored_array VALUES (3, 'x'), (1, 'y'), (3, 'z');
ALTER TABLE t_no_stored_array ADD COLUMN `n.b` Array(UInt32), ADD COLUMN `n.c` Array(UInt32), MODIFY ORDER BY (a, n.b, n.c);
SELECT sorting_key FROM system.tables WHERE database = currentDatabase() AND name = 't_no_stored_array';
INSERT INTO t_no_stored_array VALUES (3, 'u', [2], [1]), (3, 'v', [1, 2], [0, 0]), (1, 'w', [], []);
SELECT a, n.b, n.c FROM t_no_stored_array ORDER BY a, n.b, n.c;
OPTIMIZE TABLE t_no_stored_array FINAL;
SELECT a, n.b, n.c FROM t_no_stored_array ORDER BY a, n.b, n.c;

SELECT 'share_nested_offsets = 0';
CREATE TABLE t_independent (a UInt32, `n.a` Array(UInt32)) ENGINE = MergeTree ORDER BY a SETTINGS share_nested_offsets = 0;
INSERT INTO t_independent VALUES (1, [1, 2, 3]), (1, [1]), (1, []);
ALTER TABLE t_independent ADD COLUMN `n.b` Array(UInt32), MODIFY ORDER BY (a, n.b);
SELECT sorting_key FROM system.tables WHERE database = currentDatabase() AND name = 't_independent';
INSERT INTO t_independent VALUES (1, [1], [2, 1]), (1, [], [1]);
SELECT a, n.b FROM t_independent ORDER BY a, n.b;
OPTIMIZE TABLE t_independent FINAL;
SELECT a, n.b FROM t_independent ORDER BY a, n.b;

DROP TABLE t_arrays;
DROP TABLE t_alias;
DROP TABLE t_mutation;
DROP TABLE t_map;
DROP TABLE t_dropped;
DROP TABLE t_no_stored_array;
DROP TABLE t_independent;
