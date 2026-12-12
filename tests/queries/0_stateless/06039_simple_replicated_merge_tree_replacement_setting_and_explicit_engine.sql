-- Tags: zookeeper, no-shared-merge-tree
-- no-shared-merge-tree: the test is about another table engine.

-- The `replace_replicated_merge_tree_with_simple_replicated_merge_tree` setting allows the experimental engines
-- only for the tables whose engine it has replaced. A query that names such an engine itself
-- needs the `enable_simple_replicated_merge_tree` setting: `CREATE` and `RESTORE` here,
-- `ATTACH` with a full definition is in `06036_simple_replicated_merge_tree_attach_full_definition`.

DROP TABLE IF EXISTS t SYNC;
DROP TABLE IF EXISTS t_explicit SYNC;
DROP TABLE IF EXISTS t_replaced SYNC;

SET enable_simple_replicated_merge_tree = 1, replace_replicated_merge_tree_with_simple_replicated_merge_tree = 0;

CREATE TABLE t (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY key;
INSERT INTO t VALUES (1);

BACKUP TABLE t TO Memory('backup') FORMAT Null;
DROP TABLE t SYNC;

SET enable_simple_replicated_merge_tree = 0, replace_replicated_merge_tree_with_simple_replicated_merge_tree = 1;

RESTORE TABLE t FROM Memory('backup') FORMAT Null; -- { serverError SUPPORT_IS_DISABLED }
CREATE TABLE t_explicit (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t_explicit', 'r1') ORDER BY key; -- { serverError SUPPORT_IS_DISABLED }
SELECT 'tables', count() FROM system.tables WHERE database = currentDatabase() AND name IN ('t', 't_explicit');

-- The engine of this table is replaced by the setting.
CREATE TABLE t_replaced (key UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_replaced', 'r1') ORDER BY key;
SELECT 'the table with the replaced engine', count(), any(engine LIKE 'Simple%') FROM system.tables WHERE database = currentDatabase() AND name = 't_replaced';

-- The query has enabled the experimental engines only for itself.
CREATE TABLE t_explicit (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t_explicit', 'r1') ORDER BY key; -- { serverError SUPPORT_IS_DISABLED }

SET enable_simple_replicated_merge_tree = 1;
RESTORE TABLE t FROM Memory('backup') FORMAT Null;
SELECT 'the restored table', * FROM t;

DROP TABLE t SYNC;
DROP TABLE t_replaced SYNC;
