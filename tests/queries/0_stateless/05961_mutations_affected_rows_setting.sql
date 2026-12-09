-- Tags: zookeeper, no-shared-merge-tree, no-simple-replicated-merge-tree
-- Tag zookeeper: the test uses a `ReplicatedMergeTree` table.
-- Tag no-shared-merge-tree: the affected rows are counted only for `MergeTree` and `ReplicatedMergeTree`.
-- Tag no-simple-replicated-merge-tree: the affected rows are counted only for `MergeTree` and `ReplicatedMergeTree`.

-- The MergeTree setting `count_affected_rows_in_mutations` switches off the counting of `affected_rows` in `system.mutations`.
-- While it is disabled, the mutations are applied as usual and report 0. The rows are counted again once it is enabled.
-- `system.mutations` returns the rows of a table in the order of the mutations and of the commands in a mutation,
-- so the queries need no `ORDER BY`.

SELECT '-- disabled';
DROP TABLE IF EXISTS t_setting;
CREATE TABLE t_setting (id UInt64, v UInt64) ENGINE = MergeTree ORDER BY id SETTINGS count_affected_rows_in_mutations = 0;
INSERT INTO t_setting (id) SELECT number FROM numbers(10);
ALTER TABLE t_setting DELETE WHERE id < 3 SETTINGS mutations_sync = 1;
ALTER TABLE t_setting UPDATE v = 1 WHERE id < 5 SETTINGS mutations_sync = 1;
SELECT command, affected_rows FROM system.mutations WHERE database = currentDatabase() AND table = 't_setting';
SELECT count(), sum(v) FROM t_setting;

SELECT '-- enabled';
ALTER TABLE t_setting MODIFY SETTING count_affected_rows_in_mutations = 1;
ALTER TABLE t_setting DELETE WHERE id < 6 SETTINGS mutations_sync = 1;
SELECT command, affected_rows FROM system.mutations WHERE database = currentDatabase() AND table = 't_setting';
SELECT count() FROM t_setting;

-- All rows of the part are deleted, so it is replaced by an empty one: its rows are not counted either
SELECT '-- disabled, all rows';
ALTER TABLE t_setting MODIFY SETTING count_affected_rows_in_mutations = 0;
ALTER TABLE t_setting DELETE WHERE id >= 6, DELETE WHERE 1 SETTINGS mutations_sync = 1;
SELECT command, affected_rows FROM system.mutations WHERE database = currentDatabase() AND table = 't_setting';
SELECT count() FROM t_setting;
DROP TABLE t_setting;

SELECT '-- replicated';
DROP TABLE IF EXISTS t_setting_replicated SYNC;
CREATE TABLE t_setting_replicated (id UInt64, v UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_setting_replicated', 'r1') ORDER BY id
    SETTINGS count_affected_rows_in_mutations = 0;
INSERT INTO t_setting_replicated (id) SELECT number FROM numbers(10);
ALTER TABLE t_setting_replicated DELETE WHERE id < 3 SETTINGS mutations_sync = 2;
ALTER TABLE t_setting_replicated MODIFY SETTING count_affected_rows_in_mutations = 1;
ALTER TABLE t_setting_replicated UPDATE v = 1 WHERE id < 5 SETTINGS mutations_sync = 2;
SELECT command, affected_rows FROM system.mutations WHERE database = currentDatabase() AND table = 't_setting_replicated';
SELECT count(), sum(v) FROM t_setting_replicated;
DROP TABLE t_setting_replicated SYNC;
