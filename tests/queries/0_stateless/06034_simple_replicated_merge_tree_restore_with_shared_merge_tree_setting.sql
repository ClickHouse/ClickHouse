-- Tags: zookeeper, no-shared-merge-tree
-- no-shared-merge-tree: the test is about another table engine.

-- The `restore_replicated_merge_tree_to_shared_merge_tree` setting replaces the engines of the `ReplicatedMergeTree` family in `RESTORE`.
-- The engines of the `SimpleReplicatedMergeTree` family are not replaced: such a table is restored with its engine,
-- although the name of the engine contains `Replicated` as well.
-- The usual tests of `ReplicatedMergeTree` can be run with this engine, and `SimpleReplicated` is replaced with `Replicated` in their output,
-- so the test does not print the names of the engines as is.

DROP TABLE IF EXISTS t SYNC;

SET enable_simple_replicated_merge_tree = 1;

CREATE TABLE t (key UInt64, value UInt64) ENGINE = SimpleReplicatedReplacingMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY key;
INSERT INTO t VALUES (1, 1);
INSERT INTO t VALUES (1, 2);

BACKUP TABLE t TO Memory('backup') FORMAT Null;
DROP TABLE t SYNC;

SET restore_replicated_merge_tree_to_shared_merge_tree = 1;

RESTORE TABLE t FROM Memory('backup') FORMAT Null;
SELECT engine LIKE 'Simple%ReplacingMergeTree' FROM system.tables WHERE database = currentDatabase() AND name = 't';
SELECT * FROM t FINAL;

DROP TABLE t SYNC;

-- The setting makes `RESTORE` skip the comparison of the definition of an existing table with the definition in the backup,
-- because it changes the engine. It does not change the engine of this table, so the definitions are compared as usual.
CREATE TABLE t (key UInt64, value UInt64, extra UInt64) ENGINE = SimpleReplicatedReplacingMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY key;

RESTORE TABLE t FROM Memory('backup') FORMAT Null; -- { serverError CANNOT_RESTORE_TABLE }
SELECT count() FROM t;

RESTORE TABLE t FROM Memory('backup') SETTINGS allow_different_table_def = 1 FORMAT Null;
SELECT * FROM t FINAL;

DROP TABLE t SYNC;
