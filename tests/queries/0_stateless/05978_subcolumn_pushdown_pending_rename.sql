-- A part can still have a standalone column named like a subcolumn (`n.null`) while a rename or a drop of that column
-- is pending. The reader resolves the flattened name against the part, so the subcolumn must not be pushed down then.

DROP TABLE IF EXISTS t_rename;
DROP TABLE IF EXISTS t_drop;

CREATE TABLE t_rename (id UInt64, n Nullable(UInt64), `n.null` UInt8)
ENGINE = MergeTree ORDER BY id
SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0;
INSERT INTO t_rename VALUES (1, NULL, 42), (2, 7, 43);
SYSTEM STOP MERGES t_rename;
ALTER TABLE t_rename RENAME COLUMN `n.null` TO `n.old` SETTINGS alter_sync = 0, mutations_sync = 0;

SELECT 'rename';
SELECT getSubcolumn(n, 'null') FROM (SELECT id, n FROM t_rename) ORDER BY id SETTINGS optimize_push_subcolumns_into_subqueries = 0;
SELECT getSubcolumn(n, 'null') FROM (SELECT id, n FROM t_rename) ORDER BY id SETTINGS optimize_push_subcolumns_into_subqueries = 1;

CREATE TABLE t_drop (id UInt64, n Nullable(UInt64), `n.null` UInt8)
ENGINE = MergeTree ORDER BY id
SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0;
INSERT INTO t_drop VALUES (1, NULL, 0), (2, 7, 1);
SYSTEM STOP MERGES t_drop;
ALTER TABLE t_drop DROP COLUMN `n.null` SETTINGS alter_sync = 0, mutations_sync = 0;

SELECT 'drop';
SELECT getSubcolumn(n, 'null') FROM (SELECT id, n FROM t_drop) ORDER BY id SETTINGS optimize_push_subcolumns_into_subqueries = 0;
SELECT getSubcolumn(n, 'null') FROM (SELECT id, n FROM t_drop) ORDER BY id SETTINGS optimize_push_subcolumns_into_subqueries = 1;

DROP TABLE t_rename;
DROP TABLE t_drop;
