-- A projection that stores the virtual column `_part_offset` can also read a table column whose name contains `_part_offset`.

DROP TABLE IF EXISTS t_insert, t_wide, t_compact, t_merge;

SELECT 'INSERT';
CREATE TABLE t_insert
(
    id UInt64,
    file_part_offset UInt64,
    PROJECTION p (SELECT id, file_part_offset, _part_offset ORDER BY file_part_offset)
)
ENGINE = MergeTree ORDER BY tuple();

INSERT INTO t_insert VALUES (1, 30), (2, 10), (3, 20);
SELECT file_part_offset, id, _parent_part_offset FROM mergeTreeProjection(currentDatabase(), t_insert, p) ORDER BY file_part_offset;

SELECT 'UPDATE';
ALTER TABLE t_insert UPDATE file_part_offset = file_part_offset + 100 WHERE 1 SETTINGS mutations_sync = 2;
SELECT file_part_offset, id, _parent_part_offset FROM mergeTreeProjection(currentDatabase(), t_insert, p) ORDER BY file_part_offset;

SELECT 'MATERIALIZE PROJECTION, Wide part';
CREATE TABLE t_wide (id UInt64, file_part_offset UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_wide VALUES (1, 30), (2, 10), (3, 20);
ALTER TABLE t_wide ADD PROJECTION p (SELECT id, file_part_offset, _part_offset ORDER BY file_part_offset);
ALTER TABLE t_wide MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;
SELECT part_type FROM system.parts WHERE database = currentDatabase() AND table = 't_wide' AND active;
SELECT file_part_offset, id, _parent_part_offset FROM mergeTreeProjection(currentDatabase(), t_wide, p) ORDER BY file_part_offset;

SELECT 'MATERIALIZE PROJECTION, Compact part';
CREATE TABLE t_compact (id UInt64, file_part_offset UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS min_bytes_for_wide_part = 1000000000;
INSERT INTO t_compact VALUES (1, 30), (2, 10), (3, 20);
ALTER TABLE t_compact ADD PROJECTION p (SELECT id, file_part_offset, _part_offset ORDER BY file_part_offset);
ALTER TABLE t_compact MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;
SELECT part_type FROM system.parts WHERE database = currentDatabase() AND table = 't_compact' AND active;
SELECT file_part_offset, id, _parent_part_offset FROM mergeTreeProjection(currentDatabase(), t_compact, p) ORDER BY file_part_offset;

SELECT 'Merge';
CREATE TABLE t_merge
(
    id UInt64,
    b UInt64,
    file_part_offset UInt64,
    x UInt64 ALIAS b,
    PROJECTION p (SELECT id, x, _part_offset ORDER BY id)
)
ENGINE = MergeTree ORDER BY tuple();

INSERT INTO t_merge (id, b, file_part_offset) VALUES (2, 20, 60);
INSERT INTO t_merge (id, b, file_part_offset) VALUES (1, 10, 50);
ALTER TABLE t_merge MODIFY COLUMN x UInt64 ALIAS file_part_offset;
OPTIMIZE TABLE t_merge FINAL;
SELECT id, file_part_offset, _parent_part_offset FROM mergeTreeProjection(currentDatabase(), t_merge, p) ORDER BY id;

DROP TABLE t_insert, t_wide, t_compact, t_merge;
