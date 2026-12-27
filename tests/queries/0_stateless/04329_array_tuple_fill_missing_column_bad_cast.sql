-- Tags: no-random-merge-tree-settings

-- ADD COLUMN: missing Array(Tuple(...)) column borrows offsets from a sibling Nested array.
DROP TABLE IF EXISTS t_add_memory;
CREATE TABLE t_add_memory (`n.a` Array(Tuple(aa UInt64))) ENGINE = Memory;
INSERT INTO t_add_memory SELECT [tuple(1), tuple(2), tuple(3)];
ALTER TABLE t_add_memory ADD COLUMN `n.b` Array(Tuple(bb UInt64));
SELECT * FROM t_add_memory;

ALTER TABLE t_add_memory ADD COLUMN `n.c` Array(Tuple(p Int, q String));
SELECT * FROM t_add_memory;
DROP TABLE t_add_memory;

-- ADD COLUMN: a Nested member missing from a MergeTree part borrows offsets from another member.
DROP TABLE IF EXISTS t_missing_nested;
CREATE TABLE t_missing_nested (c0 Int, `n.a` Array(Int)) ENGINE = MergeTree() ORDER BY tuple();
INSERT INTO t_missing_nested VALUES (1, [5]);
ALTER TABLE t_missing_nested ADD COLUMN `n.c1` Array(Tuple(c2 Int));
INSERT INTO t_missing_nested (c0) VALUES (2);
SELECT c0, `n.c1` FROM t_missing_nested ORDER BY c0;
DROP TABLE t_missing_nested;

-- A subcolumn whose own value type is a Tuple must keep its Tuple wrapper.
DROP TABLE IF EXISTS t_missing_nested_subcolumn;
CREATE TABLE t_missing_nested_subcolumn (c0 Int, `n.a` Array(Int)) ENGINE = MergeTree() ORDER BY tuple();
INSERT INTO t_missing_nested_subcolumn VALUES (1, [5]);
ALTER TABLE t_missing_nested_subcolumn ADD COLUMN `n.c1` Array(Tuple(x Tuple(a Int, b Int), y Int));
SELECT `n.c1.x`, `n.c1.y` FROM t_missing_nested_subcolumn FORMAT JSONEachRow;
DROP TABLE t_missing_nested_subcolumn;
