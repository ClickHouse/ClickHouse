-- Tags: zookeeper, no-shared-merge-tree
-- zookeeper: the test creates a Replicated database.
-- no-shared-merge-tree: the test is about another table engine.

-- A refresh without APPEND creates the inner table again from its stored definition, and it does not run with the settings
-- of the session that created the view. So the engine does not need `enable_simple_replicated_merge_tree` for it,
-- and `replace_replicated_merge_tree_with_simple_replicated_merge_tree` does not replace the engine of a table that was created without it.

-- The names of the engines are not printed: they are replaced in the output of the tests that are run with the new engine.

DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier} SYNC;
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Replicated('/clickhouse/06022_simple_replicated_merge_tree_refreshable_view_target/{database}', 'shard1', 'replica1') FORMAT Null;
USE {CLICKHOUSE_DATABASE_1:Identifier};

SET enable_simple_replicated_merge_tree = 1;
CREATE MATERIALIZED VIEW mv REFRESH EVERY 1 YEAR (id UInt64)
    ENGINE = SimpleReplicatedMergeTree ORDER BY id EMPTY
    AS SELECT number AS id FROM numbers(10) FORMAT Null;
SYSTEM REFRESH VIEW mv;
SYSTEM WAIT VIEW mv;
SELECT count(), sum(id) FROM mv;
SELECT engine LIKE 'Simple%' FROM system.tables WHERE database = currentDatabase() AND name = (SELECT target_table FROM system.tables WHERE database = currentDatabase() AND name = 'mv');

SET enable_simple_replicated_merge_tree = 0, replace_replicated_merge_tree_with_simple_replicated_merge_tree = 0;
CREATE MATERIALIZED VIEW mv_replicated REFRESH EVERY 1 YEAR (id UInt64)
    ENGINE = ReplicatedMergeTree ORDER BY id EMPTY
    AS SELECT number AS id FROM numbers(20) FORMAT Null;
SYSTEM REFRESH VIEW mv_replicated;
SYSTEM WAIT VIEW mv_replicated;
SELECT count(), sum(id) FROM mv_replicated;
SELECT engine LIKE 'Simple%' FROM system.tables WHERE database = currentDatabase() AND name = (SELECT target_table FROM system.tables WHERE database = currentDatabase() AND name = 'mv_replicated');

DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier} SYNC;
