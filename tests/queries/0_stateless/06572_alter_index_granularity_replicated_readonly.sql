-- Tags: zookeeper, no-replicated-database, no-shared-merge-tree
-- no-replicated-database: granularity changes are refused in a Replicated database, covered by 05877
-- no-shared-merge-tree: SharedMergeTree allows altering index_granularity and index_granularity_bytes

-- On ReplicatedMergeTree both settings stay readonly: they are immutable table-identity fields stored
-- in Keeper that every replica must match. A non-default index_granularity makes RESET an actual change.
DROP TABLE IF EXISTS t_alter_granularity_repl;
CREATE TABLE t_alter_granularity_repl (a UInt64)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_alter_granularity_repl', 'r1') ORDER BY a
SETTINGS index_granularity = 4096;
ALTER TABLE t_alter_granularity_repl MODIFY SETTING index_granularity = 2048; -- { serverError READONLY_SETTING }
ALTER TABLE t_alter_granularity_repl MODIFY SETTING index_granularity_bytes = 1000000; -- { serverError READONLY_SETTING }
ALTER TABLE t_alter_granularity_repl RESET SETTING index_granularity; -- { serverError READONLY_SETTING }
DROP TABLE t_alter_granularity_repl;
