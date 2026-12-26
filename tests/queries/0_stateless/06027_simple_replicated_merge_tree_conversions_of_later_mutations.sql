-- Tags: zookeeper, no-shared-merge-tree
-- no-shared-merge-tree: the test is about another table engine.

-- A replica applies the metadata of an `ALTER` at once, without waiting for the mutations of the previous `ALTER` queries.
-- But the mutations before an `ALTER` are applied to a part with the metadata that the table had before it.
-- Here the type of the column can be changed only after the `UPDATE` has made its value convertible,
-- so the mutation of the `RENAME` and the `UPDATE` must read the column as a `String`.
-- (A part in the compact format is rewritten as a whole by every mutation, and in the wide format only the changed columns are.)

SET enable_simple_replicated_merge_tree = 1;

DROP TABLE IF EXISTS t_compact SYNC;
DROP TABLE IF EXISTS t_wide SYNC;

CREATE TABLE t_compact (k UInt64, u UInt64, v String) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t_compact', 'r1') ORDER BY k
    SETTINGS min_bytes_for_wide_part = 10000000000, min_rows_for_wide_part = 0;
CREATE TABLE t_wide (k UInt64, u UInt64, v String) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t_wide', 'r1') ORDER BY k
    SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_compact VALUES (1, 1, 'oops');
INSERT INTO t_wide VALUES (1, 1, 'oops');

SELECT 't_compact', part_type FROM system.parts WHERE database = currentDatabase() AND table = 't_compact' AND active;
SELECT 't_wide', part_type FROM system.parts WHERE database = currentDatabase() AND table = 't_wide' AND active;

SYSTEM STOP MERGES t_compact;
ALTER TABLE t_compact RENAME COLUMN u TO u2 SETTINGS alter_sync = 0;
ALTER TABLE t_compact UPDATE v = '1' WHERE 1 SETTINGS mutations_sync = 0;
ALTER TABLE t_compact MODIFY COLUMN v UInt8 SETTINGS alter_sync = 0;
SYSTEM START MERGES t_compact;

SYSTEM STOP MERGES t_wide;
ALTER TABLE t_wide RENAME COLUMN u TO u2 SETTINGS alter_sync = 0;
ALTER TABLE t_wide UPDATE v = '1' WHERE 1 SETTINGS mutations_sync = 0;
ALTER TABLE t_wide MODIFY COLUMN v UInt8 SETTINGS alter_sync = 0;
SYSTEM START MERGES t_wide;

-- It waits for all mutations, and it throws if one of them fails.
ALTER TABLE t_compact DELETE WHERE 0 SETTINGS mutations_sync = 2;
ALTER TABLE t_wide DELETE WHERE 0 SETTINGS mutations_sync = 2;

SELECT 't_compact', * FROM t_compact;
SELECT 't_wide', * FROM t_wide;
SELECT table, name, type FROM system.columns WHERE database = currentDatabase() AND table IN ('t_compact', 't_wide') ORDER BY table, position;
SELECT 'unfinished mutations', count() FROM system.mutations WHERE database = currentDatabase() AND table IN ('t_compact', 't_wide') AND NOT is_done;

DROP TABLE t_compact SYNC;
DROP TABLE t_wide SYNC;
