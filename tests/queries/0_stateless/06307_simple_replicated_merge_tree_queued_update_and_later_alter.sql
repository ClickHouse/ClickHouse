-- Tags: zookeeper, no-shared-merge-tree
-- no-shared-merge-tree: the test is about another table engine.

-- An `UPDATE` is queued, and a later `ALTER` changes the type or the default of a column that the `UPDATE` reads.
-- The table has the metadata of the `ALTER` at once, and the mutations are done later, in their order:
-- the `UPDATE` is executed with the metadata that the table had before the `ALTER`.

SET enable_simple_replicated_merge_tree = 1;

DROP TABLE IF EXISTS t_queued_update SYNC;

-- The condition reads a column that the part does not have: it gets the default that the column had when the `UPDATE` was created.
CREATE TABLE t_queued_update (k UInt64, u UInt64)
ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t_queued_update_default', 'r1')
ORDER BY k
SETTINGS max_replicated_merges_in_queue = 0, max_replicated_mutations_in_queue = 0;

INSERT INTO t_queued_update VALUES (1, 0);

ALTER TABLE t_queued_update ADD COLUMN v UInt8 DEFAULT 1 SETTINGS alter_sync = 0;
ALTER TABLE t_queued_update UPDATE u = 100 WHERE v = 1 SETTINGS mutations_sync = 0;
ALTER TABLE t_queued_update MODIFY COLUMN v UInt16 DEFAULT 1 SETTINGS alter_sync = 0;

ALTER TABLE t_queued_update MODIFY SETTING max_replicated_merges_in_queue = 16, max_replicated_mutations_in_queue = 16;
ALTER TABLE t_queued_update DELETE WHERE 0 SETTINGS mutations_sync = 1;
SELECT 'default of a missing column', k, u, v FROM t_queued_update ORDER BY k;

DROP TABLE t_queued_update SYNC;

-- The condition gives another value with the new type of the column: the rows that the `UPDATE` changes are looked for
-- with the previous type as well.
CREATE TABLE t_queued_update (k UInt64, v UInt8)
ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t_queued_update_condition', 'r1')
ORDER BY k
SETTINGS max_replicated_merges_in_queue = 0, max_replicated_mutations_in_queue = 0;

INSERT INTO t_queued_update VALUES (1, 1);

ALTER TABLE t_queued_update UPDATE v = 2 WHERE bitNot(v) = 254 SETTINGS mutations_sync = 0;
ALTER TABLE t_queued_update MODIFY COLUMN v UInt16 SETTINGS alter_sync = 0;

ALTER TABLE t_queued_update MODIFY SETTING max_replicated_merges_in_queue = 16, max_replicated_mutations_in_queue = 16;
ALTER TABLE t_queued_update DELETE WHERE 0 SETTINGS mutations_sync = 1;
SELECT 'condition with the previous type', k, v, toTypeName(v) FROM t_queued_update ORDER BY k;

DROP TABLE t_queued_update SYNC;

-- The `UPDATE` makes the value convertible to the new type, and its condition cannot be evaluated with the new type at all.
CREATE TABLE t_queued_update (k UInt64, v String)
ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t_queued_update_convertible', 'r1')
ORDER BY k
SETTINGS max_replicated_merges_in_queue = 0, max_replicated_mutations_in_queue = 0;

INSERT INTO t_queued_update VALUES (1, 'oops');

ALTER TABLE t_queued_update UPDATE v = '1' WHERE v = 'oops' SETTINGS mutations_sync = 0;
ALTER TABLE t_queued_update MODIFY COLUMN v UInt8 SETTINGS alter_sync = 0;

ALTER TABLE t_queued_update MODIFY SETTING max_replicated_merges_in_queue = 16, max_replicated_mutations_in_queue = 16;
ALTER TABLE t_queued_update DELETE WHERE 0 SETTINGS mutations_sync = 1;
SELECT 'value made convertible', k, v, toTypeName(v) FROM t_queued_update ORDER BY k;

DROP TABLE t_queued_update SYNC;
