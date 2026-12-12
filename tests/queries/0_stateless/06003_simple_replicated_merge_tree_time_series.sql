-- Tags: zookeeper, no-shared-merge-tree, no-replicated-database
-- no-shared-merge-tree: the test is about another table engine.
-- no-replicated-database: the test uses the paths of the tables in Keeper.

-- The engines of the inner tables of a `TimeSeries` table that are not declared are generated with the replication type
-- of the declared engines. The `SimpleReplicated*MergeTree` engines are not supported there yet: the generated inner tables
-- would not be replicated, so the tags of the replicated samples would be missing on the other replicas.

SET allow_experimental_time_series_table = 1;
SET enable_simple_replicated_merge_tree = 1;

DROP TABLE IF EXISTS ts SYNC;

CREATE TABLE ts ENGINE = TimeSeries SAMPLES ENGINE = SimpleReplicatedAggregatingMergeTree('/clickhouse/tables/{database}/ts/samples', 'r1'); -- { serverError NOT_IMPLEMENTED }
CREATE TABLE ts ENGINE = TimeSeries TAGS ENGINE = SimpleReplicatedReplacingMergeTree('/clickhouse/tables/{database}/ts/tags', 'r1'); -- { serverError NOT_IMPLEMENTED }

-- The setting that replaces the table engines does not change the engines of the inner tables.
SET replace_replicated_merge_tree_with_simple_replicated_merge_tree = 1;

CREATE TABLE ts ENGINE = TimeSeries SAMPLES ENGINE = ReplicatedAggregatingMergeTree('/clickhouse/tables/{database}/ts/samples', 'r1');

SELECT 'inner tables', count() > 1, 'replicated', countIf(engine LIKE 'Replicated%MergeTree') = count(), 'replaced', countIf(engine LIKE 'SimpleReplicated%')
FROM system.tables WHERE database = currentDatabase() AND name LIKE '.inner%';

DROP TABLE ts SYNC;
