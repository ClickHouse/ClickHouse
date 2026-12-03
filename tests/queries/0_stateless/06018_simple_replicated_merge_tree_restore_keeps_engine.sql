-- Tags: zookeeper, no-shared-merge-tree
-- no-shared-merge-tree: the test is about another table engine.

-- `RESTORE` creates a table with the definition that is in the backup, and compares the definition of the created table with it.
-- So the `replace_replicated_merge_tree_with_simple_replicated_merge_tree` setting, which is for `CREATE`,
-- does not replace the engine of a table that is restored.
-- The usual tests of `ReplicatedMergeTree` are run with this setting, and `SimpleReplicated` is replaced with `Replicated` in their output,
-- so the test does not print the names of the engines as is.

DROP TABLE IF EXISTS t SYNC;

SET enable_simple_replicated_merge_tree = 0, replace_replicated_merge_tree_with_simple_replicated_merge_tree = 0;

CREATE TABLE t (key UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY key;
INSERT INTO t VALUES (1);
SELECT engine LIKE 'Simple%' FROM system.tables WHERE database = currentDatabase() AND name = 't';

BACKUP TABLE t TO Memory('backup') FORMAT Null;
DROP TABLE t SYNC;

SET replace_replicated_merge_tree_with_simple_replicated_merge_tree = 1;

RESTORE TABLE t FROM Memory('backup') FORMAT Null;
SELECT engine LIKE 'Simple%' FROM system.tables WHERE database = currentDatabase() AND name = 't';
SELECT * FROM t;

DROP TABLE t SYNC;
