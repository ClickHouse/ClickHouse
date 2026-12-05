-- Tags: zookeeper, no-shared-merge-tree
-- no-shared-merge-tree: the test is about another table engine.

-- The engine is experimental, and the setting is needed for every query that creates a table from a definition that the user gives.
-- `RESTORE` is such a query, as well as `CREATE`.

DROP TABLE IF EXISTS t SYNC;

-- The settings can be enabled in the profile if the tests of `ReplicatedMergeTree` are run with this engine.
SET enable_simple_replicated_merge_tree = 1, replace_replicated_merge_tree_with_simple_replicated_merge_tree = 0;

CREATE TABLE t (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY key;
INSERT INTO t VALUES (1);

BACKUP TABLE t TO Memory('backup') FORMAT Null;
DROP TABLE t SYNC;

SET enable_simple_replicated_merge_tree = 0;
RESTORE TABLE t FROM Memory('backup') FORMAT Null; -- { serverError SUPPORT_IS_DISABLED }
SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = 't';

SET enable_simple_replicated_merge_tree = 1;
RESTORE TABLE t FROM Memory('backup') FORMAT Null;
SELECT * FROM t;

DROP TABLE t SYNC;
