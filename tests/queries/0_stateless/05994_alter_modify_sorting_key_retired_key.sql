-- Tags: no-shared-merge-tree
-- no-shared-merge-tree: the engine does not support ALTER TABLE ... MODIFY ORDER BY to arbitrary keys yet

-- A previous sorting key whose columns were altered becomes an empty key (`PREVIOUS ORDER BY tuple()`): nothing is known
-- about the order of the data parts that have it, not even by the columns that the engine adds to the sorting key
-- (the version column of VersionedCollapsingMergeTree). A part with such a key can come back with ATTACH PARTITION.

SET allow_experimental_modify_sorting_key = 1;
SET optimize_on_insert = 0;

DROP TABLE IF EXISTS t_modify_key_retired;
DROP TABLE IF EXISTS t_modify_key_retired_empty;

CREATE TABLE t_modify_key_retired (a UInt64, s Int8, v UInt64)
ENGINE = VersionedCollapsingMergeTree(s, v) ORDER BY a
SETTINGS merge_parts_with_previous_sorting_key = 0;

SYSTEM STOP MERGES t_modify_key_retired;
-- The rows are sorted by `a`, so their versions are in the order 1, 2, 1.
INSERT INTO t_modify_key_retired VALUES (1, 1, 1), (2, 1, 2), (3, -1, 1);
ALTER TABLE t_modify_key_retired DETACH PARTITION tuple();
ALTER TABLE t_modify_key_retired MODIFY ORDER BY tuple();
ALTER TABLE t_modify_key_retired DROP COLUMN a;
SELECT extract(create_table_query, 'ORDER BY (.*) SETTINGS') FROM system.tables WHERE database = currentDatabase() AND name = 't_modify_key_retired';
ALTER TABLE t_modify_key_retired ATTACH PARTITION tuple();
SELECT rows, sorting_key_version FROM system.parts WHERE database = currentDatabase() AND table = 't_modify_key_retired' AND active;

SELECT '-- FINAL sorts the rows of the part: the rows with the version 1 cancel each other';
SELECT v, s FROM t_modify_key_retired FINAL ORDER BY v, s;

SELECT '-- the same after the table is loaded again';
DETACH TABLE t_modify_key_retired SYNC;
ATTACH TABLE t_modify_key_retired;
SELECT v, s FROM t_modify_key_retired FINAL ORDER BY v, s;

SELECT '-- a merge sorts the rows of the part';
SYSTEM START MERGES t_modify_key_retired;
OPTIMIZE TABLE t_modify_key_retired FINAL;
SELECT rows, sorting_key_version FROM system.parts WHERE database = currentDatabase() AND table = 't_modify_key_retired' AND active;
SELECT v, s FROM t_modify_key_retired ORDER BY v, s;

SELECT '-- a previous sorting key that really had no columns is the same key, so its parts are sorted again as well';
CREATE TABLE t_modify_key_retired_empty (a UInt64, s Int8, v UInt64)
ENGINE = VersionedCollapsingMergeTree(s, v) ORDER BY tuple()
SETTINGS merge_parts_with_previous_sorting_key = 0;

SYSTEM STOP MERGES t_modify_key_retired_empty;
INSERT INTO t_modify_key_retired_empty VALUES (2, 1, 1), (1, 1, 2), (2, -1, 1);
ALTER TABLE t_modify_key_retired_empty MODIFY ORDER BY a;
INSERT INTO t_modify_key_retired_empty VALUES (1, -1, 2), (3, 1, 3);
SELECT extract(create_table_query, 'ORDER BY (.*) SETTINGS') FROM system.tables WHERE database = currentDatabase() AND name = 't_modify_key_retired_empty';
SELECT rows, sorting_key_version FROM system.parts WHERE database = currentDatabase() AND table = 't_modify_key_retired_empty' AND active ORDER BY name;
SELECT a, v, s FROM t_modify_key_retired_empty FINAL ORDER BY a, v, s;
SYSTEM START MERGES t_modify_key_retired_empty;
OPTIMIZE TABLE t_modify_key_retired_empty FINAL;
SELECT rows, sorting_key_version FROM system.parts WHERE database = currentDatabase() AND table = 't_modify_key_retired_empty' AND active;
SELECT a, v, s FROM t_modify_key_retired_empty ORDER BY a, v, s;

DROP TABLE t_modify_key_retired;
DROP TABLE t_modify_key_retired_empty;
