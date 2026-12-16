-- A subcolumn of a column with a pending RENAME COLUMN must have the patches of a lightweight UPDATE made before the rename applied.

SET enable_lightweight_update = 1;

DROP TABLE IF EXISTS t_lwu_rename_sub_v1;

CREATE TABLE t_lwu_rename_sub_v1 (k UInt32, t Tuple(a UInt32, b String), m Map(String, UInt32), arr Array(UInt32), n Nullable(UInt32), j JSON)
ENGINE = MergeTree ORDER BY k
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v1';

SYSTEM STOP MERGES t_lwu_rename_sub_v1;

INSERT INTO t_lwu_rename_sub_v1 VALUES (1, (10, 'old'), {'a': 1}, [1], NULL, '{"k": 1}'), (2, (11, 'two'), {'z': 9}, [7, 8, 9], 4, '{"k": 3}');

UPDATE t_lwu_rename_sub_v1 SET t = (20, 'new'), m = map('b', 2, 'c', 3), arr = [2, 3], n = 5 WHERE k = 1;
UPDATE t_lwu_rename_sub_v1 SET j = '{"k": 4}', arr = [5] WHERE k = 2;

ALTER TABLE t_lwu_rename_sub_v1 RENAME COLUMN t TO t2, RENAME COLUMN m TO m2, RENAME COLUMN arr TO arr2, RENAME COLUMN n TO n2, RENAME COLUMN j TO j2
SETTINGS alter_sync = 0, mutations_sync = 0;

SELECT k, t2.a, t2.b, m2.keys, m2.values, arr2.size0, n2.null, j2.k FROM t_lwu_rename_sub_v1 ORDER BY k;
SELECT k FROM t_lwu_rename_sub_v1 PREWHERE t2.a = 20 ORDER BY k;
SELECT k, t2, m2, arr2, n2, j2 FROM t_lwu_rename_sub_v1 ORDER BY k;

DROP TABLE t_lwu_rename_sub_v1;

DROP TABLE IF EXISTS t_lwu_rename_sub_v2;

CREATE TABLE t_lwu_rename_sub_v2 (k UInt32, t Tuple(a UInt32, b String), m Map(String, UInt32), arr Array(UInt32), n Nullable(UInt32), j JSON)
ENGINE = MergeTree ORDER BY k
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v2';

SYSTEM STOP MERGES t_lwu_rename_sub_v2;

INSERT INTO t_lwu_rename_sub_v2 VALUES (1, (10, 'old'), {'a': 1}, [1], NULL, '{"k": 1}'), (2, (11, 'two'), {'z': 9}, [7, 8, 9], 4, '{"k": 3}');

UPDATE t_lwu_rename_sub_v2 SET t = (20, 'new'), m = map('b', 2, 'c', 3), arr = [2, 3], n = 5 WHERE k = 1;
UPDATE t_lwu_rename_sub_v2 SET j = '{"k": 4}', arr = [5] WHERE k = 2;

ALTER TABLE t_lwu_rename_sub_v2 RENAME COLUMN t TO t2, RENAME COLUMN m TO m2, RENAME COLUMN arr TO arr2, RENAME COLUMN n TO n2, RENAME COLUMN j TO j2
SETTINGS alter_sync = 0, mutations_sync = 0;

SELECT k, t2.a, t2.b, m2.keys, m2.values, arr2.size0, n2.null, j2.k FROM t_lwu_rename_sub_v2 ORDER BY k;
SELECT k FROM t_lwu_rename_sub_v2 PREWHERE t2.a = 20 ORDER BY k;
SELECT k, t2, m2, arr2, n2, j2 FROM t_lwu_rename_sub_v2 ORDER BY k;

DROP TABLE t_lwu_rename_sub_v2;

-- A freed name reused by another column in the same ALTER.
DROP TABLE IF EXISTS t_lwu_rename_sub_reuse;

CREATE TABLE t_lwu_rename_sub_reuse (k UInt32, p Tuple(a UInt32), q Tuple(a UInt32))
ENGINE = MergeTree ORDER BY k
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

SYSTEM STOP MERGES t_lwu_rename_sub_reuse;

INSERT INTO t_lwu_rename_sub_reuse VALUES (1, tuple(10), tuple(100));
UPDATE t_lwu_rename_sub_reuse SET p = tuple(20) WHERE k = 1;

ALTER TABLE t_lwu_rename_sub_reuse RENAME COLUMN p TO p_old, RENAME COLUMN q TO p SETTINGS alter_sync = 0, mutations_sync = 0;

SELECT p_old.a, p.a FROM t_lwu_rename_sub_reuse;

DROP TABLE t_lwu_rename_sub_reuse;
