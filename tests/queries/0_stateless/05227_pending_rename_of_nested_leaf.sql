-- While an `ALTER TABLE ... RENAME COLUMN` of a Nested leaf was pending, reads of the renamed leaf
-- from a wide part returned default values: the reader asks for the leaf as a subcolumn of its parent
-- (`n.z` as the subcolumn `z` of `n`), while the rename is recorded under the flattened name `n.z`, so
-- the part was searched for a column that exists there only under the old name. The array sizes came
-- from the shared offsets stream, which made the result look well-formed.

DROP TABLE IF EXISTS t_pending_rename_nested;
CREATE TABLE t_pending_rename_nested (id UInt8, `n.a` Array(UInt8), `n.b` Array(String))
ENGINE = MergeTree ORDER BY tuple() SETTINGS min_bytes_for_wide_part = 0;

INSERT INTO t_pending_rename_nested VALUES (1, [7, 8], ['x', 'y']);

-- Stands in for a mutation that is still running on a big table.
SYSTEM STOP MERGES t_pending_rename_nested;
ALTER TABLE t_pending_rename_nested RENAME COLUMN `n.b` TO `n.z` SETTINGS mutations_sync = 0, alter_sync = 0;

SELECT 'while the rename is pending', id, `n.a`, `n.z` FROM t_pending_rename_nested;
SELECT 'and through ARRAY JOIN', countIf(z != '') FROM t_pending_rename_nested ARRAY JOIN `n.z` AS z;
SELECT 'sizes are unaffected', length(`n.z`) FROM t_pending_rename_nested;

SYSTEM START MERGES t_pending_rename_nested;
ALTER TABLE t_pending_rename_nested DELETE WHERE 0 SETTINGS mutations_sync = 2;

SELECT 'after it materialized', id, `n.a`, `n.z` FROM t_pending_rename_nested;

SELECT 'a leaf name may itself contain dots';
-- `n.b.c` is the leaf `b.c` of `n`, and the rename may change any part of the leaf name, so the leaf
-- must be looked up in the rename map with its full name and not only with its first segment.
DROP TABLE IF EXISTS t_pending_rename_dotted;
CREATE TABLE t_pending_rename_dotted (id UInt8, `n.a` Array(UInt8), `n.b.c` Array(String), `n.b` Array(UInt8))
ENGINE = MergeTree ORDER BY tuple() SETTINGS min_bytes_for_wide_part = 0;
INSERT INTO t_pending_rename_dotted VALUES (1, [7, 8], ['x', 'y'], [3, 4]);
SYSTEM STOP MERGES t_pending_rename_dotted;
ALTER TABLE t_pending_rename_dotted RENAME COLUMN `n.b.c` TO `n.x.y` SETTINGS mutations_sync = 0, alter_sync = 0;
SELECT 'while the rename is pending', id, `n.a`, `n.x.y`, `n.x.y.size0`, `n.b` FROM t_pending_rename_dotted;
SYSTEM START MERGES t_pending_rename_dotted;
ALTER TABLE t_pending_rename_dotted DELETE WHERE 0 SETTINGS mutations_sync = 2;
SELECT 'after it materialized', id, `n.a`, `n.x.y`, `n.x.y.size0`, `n.b` FROM t_pending_rename_dotted;
DROP TABLE t_pending_rename_dotted;

SELECT 'an unchanged longer leaf next to a renamed shorter one';
-- `n.x.y` is an unchanged leaf, and it must not be taken for the subcolumn `y` of the leaf `n.x`,
-- which is the new name of `n.b` while the rename is pending.
DROP TABLE IF EXISTS t_pending_rename_prefix;
CREATE TABLE t_pending_rename_prefix (id UInt8, `n.x.y` Array(String), `n.b` Array(UInt8))
ENGINE = MergeTree ORDER BY tuple() SETTINGS min_bytes_for_wide_part = 0;
INSERT INTO t_pending_rename_prefix VALUES (1, ['p', 'q'], [3, 4]);
SYSTEM STOP MERGES t_pending_rename_prefix;
ALTER TABLE t_pending_rename_prefix RENAME COLUMN `n.b` TO `n.x` SETTINGS mutations_sync = 0, alter_sync = 0;
SELECT 'while the rename is pending', id, `n.x.y`, `n.x.y.size0`, `n.x` FROM t_pending_rename_prefix;
SYSTEM START MERGES t_pending_rename_prefix;
ALTER TABLE t_pending_rename_prefix DELETE WHERE 0 SETTINGS mutations_sync = 2;
SELECT 'after it materialized', id, `n.x.y`, `n.x.y.size0`, `n.x` FROM t_pending_rename_prefix;
DROP TABLE t_pending_rename_prefix;

SELECT 'a subcolumn of the renamed leaf';
DROP TABLE IF EXISTS t_pending_rename_subcolumn;
CREATE TABLE t_pending_rename_subcolumn (id UInt8, `n.a` Array(UInt8), `n.b` Array(Nullable(UInt8)))
ENGINE = MergeTree ORDER BY tuple() SETTINGS min_bytes_for_wide_part = 0;
INSERT INTO t_pending_rename_subcolumn VALUES (1, [7, 8], [NULL, 5]);
SYSTEM STOP MERGES t_pending_rename_subcolumn;
ALTER TABLE t_pending_rename_subcolumn RENAME COLUMN `n.b` TO `n.x` SETTINGS mutations_sync = 0, alter_sync = 0;
SELECT 'while the rename is pending', id, `n.x`, `n.x.null`, `n.x.size0` FROM t_pending_rename_subcolumn;
SYSTEM START MERGES t_pending_rename_subcolumn;
ALTER TABLE t_pending_rename_subcolumn DELETE WHERE 0 SETTINGS mutations_sync = 2;
SELECT 'after it materialized', id, `n.x`, `n.x.null`, `n.x.size0` FROM t_pending_rename_subcolumn;
DROP TABLE t_pending_rename_subcolumn;

SELECT 'a pending rename of an ordinary column is unaffected';
DROP TABLE IF EXISTS t_pending_rename_plain;
CREATE TABLE t_pending_rename_plain (id UInt8, v String) ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0;
INSERT INTO t_pending_rename_plain VALUES (1, 'hello');
SYSTEM STOP MERGES t_pending_rename_plain;
ALTER TABLE t_pending_rename_plain RENAME COLUMN v TO w SETTINGS mutations_sync = 0, alter_sync = 0;
SELECT id, w FROM t_pending_rename_plain;
SYSTEM START MERGES t_pending_rename_plain;
ALTER TABLE t_pending_rename_plain DELETE WHERE 0 SETTINGS mutations_sync = 2;

DROP TABLE t_pending_rename_plain;
DROP TABLE t_pending_rename_nested;

SELECT 'a renamed leaf that a wide part does not store';
-- The part was written before the leaves were added, so the reader keeps their old names and finds nothing
-- under them: the leaves are read as defaults with the sizes of the other leaves.
DROP TABLE IF EXISTS t_pending_rename_missing_wide;
CREATE TABLE t_pending_rename_missing_wide (k UInt8, `n.a` Array(UInt8), `n.b` Array(UInt8))
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1, min_bytes_for_wide_part = 0;
INSERT INTO t_pending_rename_missing_wide VALUES (1, [1, 4], [2, 5]), (2, [6], [7]);
ALTER TABLE t_pending_rename_missing_wide ADD COLUMN `n.c` Array(UInt8);
ALTER TABLE t_pending_rename_missing_wide ADD COLUMN `n.d` Array(Nullable(UInt8));
SYSTEM STOP MERGES t_pending_rename_missing_wide;
ALTER TABLE t_pending_rename_missing_wide RENAME COLUMN `n.c` TO `n.e`, RENAME COLUMN `n.d` TO `n.f` SETTINGS mutations_sync = 0, alter_sync = 0;
SELECT 'while the rename is pending';
SELECT * FROM t_pending_rename_missing_wide ORDER BY k;
SELECT `n.e` FROM t_pending_rename_missing_wide ORDER BY k;
SELECT `n.a`, `n.e` FROM t_pending_rename_missing_wide ORDER BY k;
SELECT `n.e.size0`, length(`n.e`) FROM t_pending_rename_missing_wide ORDER BY k;
SELECT `n.e.size0`, `n.e` FROM t_pending_rename_missing_wide ORDER BY k SETTINGS local_filesystem_read_prefetch = 1;
SELECT `n.a.size0`, `n.e` FROM t_pending_rename_missing_wide ORDER BY k SETTINGS local_filesystem_read_prefetch = 1;
SELECT `n.f`, `n.f.null` FROM t_pending_rename_missing_wide ORDER BY k;
SELECT n FROM t_pending_rename_missing_wide ORDER BY k;
SELECT k, a, e FROM t_pending_rename_missing_wide ARRAY JOIN `n.a` AS a, `n.e` AS e ORDER BY k, a;
SELECT count() FROM t_pending_rename_missing_wide WHERE length(`n.e`) = 2;
SYSTEM START MERGES t_pending_rename_missing_wide;
ALTER TABLE t_pending_rename_missing_wide DELETE WHERE 0 SETTINGS mutations_sync = 2;
SELECT 'after it materialized';
SELECT * FROM t_pending_rename_missing_wide ORDER BY k;
SELECT `n.e` FROM t_pending_rename_missing_wide ORDER BY k;
SELECT `n.a`, `n.e` FROM t_pending_rename_missing_wide ORDER BY k;
SELECT `n.e.size0`, length(`n.e`) FROM t_pending_rename_missing_wide ORDER BY k;
SELECT `n.e.size0`, `n.e` FROM t_pending_rename_missing_wide ORDER BY k SETTINGS local_filesystem_read_prefetch = 1;
SELECT `n.a.size0`, `n.e` FROM t_pending_rename_missing_wide ORDER BY k SETTINGS local_filesystem_read_prefetch = 1;
SELECT `n.f`, `n.f.null` FROM t_pending_rename_missing_wide ORDER BY k;
SELECT n FROM t_pending_rename_missing_wide ORDER BY k;
SELECT k, a, e FROM t_pending_rename_missing_wide ARRAY JOIN `n.a` AS a, `n.e` AS e ORDER BY k, a;
SELECT count() FROM t_pending_rename_missing_wide WHERE length(`n.e`) = 2;
DROP TABLE t_pending_rename_missing_wide;

SELECT 'a leaf renamed to the old name of another leaf, wide part';
-- `n.a` is the new name of `n.c`, which the part does not store: it must not be read from the old `n.a`.
DROP TABLE IF EXISTS t_pending_rename_missing_wide;
CREATE TABLE t_pending_rename_missing_wide (k UInt8, `n.a` Array(UInt8), `n.b` Array(UInt8))
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1, min_bytes_for_wide_part = 0;
INSERT INTO t_pending_rename_missing_wide VALUES (1, [1, 4], [2, 5]), (2, [6], [7]);
ALTER TABLE t_pending_rename_missing_wide ADD COLUMN `n.c` Array(UInt8);
SYSTEM STOP MERGES t_pending_rename_missing_wide;
ALTER TABLE t_pending_rename_missing_wide RENAME COLUMN `n.a` TO `n.t`, RENAME COLUMN `n.c` TO `n.a` SETTINGS mutations_sync = 0, alter_sync = 0;
SELECT 'while the rename is pending', `n.t`, `n.a`, `n.b` FROM t_pending_rename_missing_wide ORDER BY k;
SYSTEM START MERGES t_pending_rename_missing_wide;
ALTER TABLE t_pending_rename_missing_wide DELETE WHERE 0 SETTINGS mutations_sync = 2;
SELECT 'after it materialized', `n.t`, `n.a`, `n.b` FROM t_pending_rename_missing_wide ORDER BY k;
DROP TABLE t_pending_rename_missing_wide;

SELECT 'the missing leaf renamed away and a stored leaf renamed into its name, wide part';
-- `n.c` is the new name of the stored `n.a`: it must be read from `n.a`, not filled as the `n.c` the part does not store.
DROP TABLE IF EXISTS t_pending_rename_missing_wide;
CREATE TABLE t_pending_rename_missing_wide (k UInt8, `n.a` Array(UInt8), `n.b` Array(UInt8))
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1, min_bytes_for_wide_part = 0;
INSERT INTO t_pending_rename_missing_wide VALUES (1, [1, 4], [2, 5]), (2, [6], [7]);
ALTER TABLE t_pending_rename_missing_wide ADD COLUMN `n.c` Array(UInt8);
SYSTEM STOP MERGES t_pending_rename_missing_wide;
ALTER TABLE t_pending_rename_missing_wide RENAME COLUMN `n.c` TO `n.t`, RENAME COLUMN `n.a` TO `n.c` SETTINGS mutations_sync = 0, alter_sync = 0;
SELECT 'while the rename is pending', `n.c`, `n.t`, `n.b` FROM t_pending_rename_missing_wide ORDER BY k;
SELECT 'while the rename is pending', `n.t` FROM t_pending_rename_missing_wide ORDER BY k;
SELECT 'while the rename is pending', `n.c` FROM t_pending_rename_missing_wide ORDER BY k;
SYSTEM START MERGES t_pending_rename_missing_wide;
ALTER TABLE t_pending_rename_missing_wide DELETE WHERE 0 SETTINGS mutations_sync = 2;
SELECT 'after it materialized', `n.c`, `n.t`, `n.b` FROM t_pending_rename_missing_wide ORDER BY k;
SELECT 'after it materialized', `n.t` FROM t_pending_rename_missing_wide ORDER BY k;
SELECT 'after it materialized', `n.c` FROM t_pending_rename_missing_wide ORDER BY k;
DROP TABLE t_pending_rename_missing_wide;

SELECT 'a renamed leaf that a compact part does not store';
-- The part was written before the leaves were added, so the reader keeps their old names and finds nothing
-- under them: the leaves are read as defaults with the sizes of the other leaves.
DROP TABLE IF EXISTS t_pending_rename_missing_compact;
CREATE TABLE t_pending_rename_missing_compact (k UInt8, `n.a` Array(UInt8), `n.b` Array(UInt8))
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1, min_rows_for_wide_part = 1000000000, min_bytes_for_wide_part = 1000000000;
INSERT INTO t_pending_rename_missing_compact VALUES (1, [1, 4], [2, 5]), (2, [6], [7]);
ALTER TABLE t_pending_rename_missing_compact ADD COLUMN `n.c` Array(UInt8);
ALTER TABLE t_pending_rename_missing_compact ADD COLUMN `n.d` Array(Nullable(UInt8));
SYSTEM STOP MERGES t_pending_rename_missing_compact;
ALTER TABLE t_pending_rename_missing_compact RENAME COLUMN `n.c` TO `n.e`, RENAME COLUMN `n.d` TO `n.f` SETTINGS mutations_sync = 0, alter_sync = 0;
SELECT 'while the rename is pending';
SELECT * FROM t_pending_rename_missing_compact ORDER BY k;
SELECT `n.e` FROM t_pending_rename_missing_compact ORDER BY k;
SELECT `n.a`, `n.e` FROM t_pending_rename_missing_compact ORDER BY k;
SELECT `n.e.size0`, length(`n.e`) FROM t_pending_rename_missing_compact ORDER BY k;
SELECT `n.e.size0`, `n.e` FROM t_pending_rename_missing_compact ORDER BY k SETTINGS local_filesystem_read_prefetch = 1;
SELECT `n.a.size0`, `n.e` FROM t_pending_rename_missing_compact ORDER BY k SETTINGS local_filesystem_read_prefetch = 1;
SELECT `n.f`, `n.f.null` FROM t_pending_rename_missing_compact ORDER BY k;
SELECT n FROM t_pending_rename_missing_compact ORDER BY k;
SELECT k, a, e FROM t_pending_rename_missing_compact ARRAY JOIN `n.a` AS a, `n.e` AS e ORDER BY k, a;
SELECT count() FROM t_pending_rename_missing_compact WHERE length(`n.e`) = 2;
SYSTEM START MERGES t_pending_rename_missing_compact;
ALTER TABLE t_pending_rename_missing_compact DELETE WHERE 0 SETTINGS mutations_sync = 2;
SELECT 'after it materialized';
SELECT * FROM t_pending_rename_missing_compact ORDER BY k;
SELECT `n.e` FROM t_pending_rename_missing_compact ORDER BY k;
SELECT `n.a`, `n.e` FROM t_pending_rename_missing_compact ORDER BY k;
SELECT `n.e.size0`, length(`n.e`) FROM t_pending_rename_missing_compact ORDER BY k;
SELECT `n.e.size0`, `n.e` FROM t_pending_rename_missing_compact ORDER BY k SETTINGS local_filesystem_read_prefetch = 1;
SELECT `n.a.size0`, `n.e` FROM t_pending_rename_missing_compact ORDER BY k SETTINGS local_filesystem_read_prefetch = 1;
SELECT `n.f`, `n.f.null` FROM t_pending_rename_missing_compact ORDER BY k;
SELECT n FROM t_pending_rename_missing_compact ORDER BY k;
SELECT k, a, e FROM t_pending_rename_missing_compact ARRAY JOIN `n.a` AS a, `n.e` AS e ORDER BY k, a;
SELECT count() FROM t_pending_rename_missing_compact WHERE length(`n.e`) = 2;
DROP TABLE t_pending_rename_missing_compact;

SELECT 'a leaf renamed to the old name of another leaf, compact part';
-- `n.a` is the new name of `n.c`, which the part does not store: it must not be read from the old `n.a`.
DROP TABLE IF EXISTS t_pending_rename_missing_compact;
CREATE TABLE t_pending_rename_missing_compact (k UInt8, `n.a` Array(UInt8), `n.b` Array(UInt8))
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1, min_rows_for_wide_part = 1000000000, min_bytes_for_wide_part = 1000000000;
INSERT INTO t_pending_rename_missing_compact VALUES (1, [1, 4], [2, 5]), (2, [6], [7]);
ALTER TABLE t_pending_rename_missing_compact ADD COLUMN `n.c` Array(UInt8);
SYSTEM STOP MERGES t_pending_rename_missing_compact;
ALTER TABLE t_pending_rename_missing_compact RENAME COLUMN `n.a` TO `n.t`, RENAME COLUMN `n.c` TO `n.a` SETTINGS mutations_sync = 0, alter_sync = 0;
SELECT 'while the rename is pending', `n.t`, `n.a`, `n.b` FROM t_pending_rename_missing_compact ORDER BY k;
SYSTEM START MERGES t_pending_rename_missing_compact;
ALTER TABLE t_pending_rename_missing_compact DELETE WHERE 0 SETTINGS mutations_sync = 2;
SELECT 'after it materialized', `n.t`, `n.a`, `n.b` FROM t_pending_rename_missing_compact ORDER BY k;
DROP TABLE t_pending_rename_missing_compact;

SELECT 'the missing leaf renamed away and a stored leaf renamed into its name, compact part';
-- `n.c` is the new name of the stored `n.a`: it must be read from `n.a`, not filled as the `n.c` the part does not store.
DROP TABLE IF EXISTS t_pending_rename_missing_compact;
CREATE TABLE t_pending_rename_missing_compact (k UInt8, `n.a` Array(UInt8), `n.b` Array(UInt8))
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1, min_rows_for_wide_part = 1000000000, min_bytes_for_wide_part = 1000000000;
INSERT INTO t_pending_rename_missing_compact VALUES (1, [1, 4], [2, 5]), (2, [6], [7]);
ALTER TABLE t_pending_rename_missing_compact ADD COLUMN `n.c` Array(UInt8);
SYSTEM STOP MERGES t_pending_rename_missing_compact;
ALTER TABLE t_pending_rename_missing_compact RENAME COLUMN `n.c` TO `n.t`, RENAME COLUMN `n.a` TO `n.c` SETTINGS mutations_sync = 0, alter_sync = 0;
SELECT 'while the rename is pending', `n.c`, `n.t`, `n.b` FROM t_pending_rename_missing_compact ORDER BY k;
SELECT 'while the rename is pending', `n.t` FROM t_pending_rename_missing_compact ORDER BY k;
SELECT 'while the rename is pending', `n.c` FROM t_pending_rename_missing_compact ORDER BY k;
SYSTEM START MERGES t_pending_rename_missing_compact;
ALTER TABLE t_pending_rename_missing_compact DELETE WHERE 0 SETTINGS mutations_sync = 2;
SELECT 'after it materialized', `n.c`, `n.t`, `n.b` FROM t_pending_rename_missing_compact ORDER BY k;
SELECT 'after it materialized', `n.t` FROM t_pending_rename_missing_compact ORDER BY k;
SELECT 'after it materialized', `n.c` FROM t_pending_rename_missing_compact ORDER BY k;
DROP TABLE t_pending_rename_missing_compact;
