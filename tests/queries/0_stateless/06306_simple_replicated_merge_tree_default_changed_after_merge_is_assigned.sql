-- Tags: zookeeper, no-shared-merge-tree, no-replicated-database
-- no-shared-merge-tree: the test is about another table engine.
-- no-replicated-database: the test stops the background operations of the only replica of the table. With a `Replicated` database
-- the table has a replica on every replica of the database, and another replica would do the merge before the `ALTER`.

SET enable_simple_replicated_merge_tree = 1;

DROP TABLE IF EXISTS t_default_after_merge SYNC;

-- The merge is assigned before the `ALTER` that widens the type and changes the default, and it is done after it.
-- Its source parts cannot be mutated anymore, and it is not done with the current metadata: it leaves the column out.
CREATE TABLE t_default_after_merge (k UInt64)
ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t_default_after_merge', 'r1')
ORDER BY k
SETTINGS max_replicated_merges_in_queue = 0, max_replicated_mutations_in_queue = 0;

INSERT INTO t_default_after_merge VALUES (1);
INSERT INTO t_default_after_merge VALUES (2);

ALTER TABLE t_default_after_merge ADD COLUMN v UInt8 DEFAULT 1 SETTINGS alter_sync = 0;

SYSTEM STOP REPLICATION QUEUES t_default_after_merge;
OPTIMIZE TABLE t_default_after_merge FINAL SETTINGS alter_sync = 0;
ALTER TABLE t_default_after_merge MODIFY COLUMN v UInt16 DEFAULT 300 SETTINGS alter_sync = 0;

SELECT 'merge assigned before', k, v FROM t_default_after_merge ORDER BY k;
SYSTEM START REPLICATION QUEUES t_default_after_merge;
SYSTEM SYNC REPLICA t_default_after_merge;
SELECT 'merge assigned before', k, v FROM t_default_after_merge ORDER BY k;
SELECT 'merge assigned before, parts', count() FROM system.parts WHERE database = currentDatabase() AND table = 't_default_after_merge' AND active;

ALTER TABLE t_default_after_merge MODIFY SETTING max_replicated_merges_in_queue = 16, max_replicated_mutations_in_queue = 16;
ALTER TABLE t_default_after_merge DELETE WHERE 0 SETTINGS mutations_sync = 1;
SELECT 'merge assigned before', k, v FROM t_default_after_merge ORDER BY k;

DROP TABLE t_default_after_merge SYNC;
