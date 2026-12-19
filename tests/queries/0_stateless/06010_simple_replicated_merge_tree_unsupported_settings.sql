-- Tags: zookeeper, no-shared-merge-tree, no-replicated-database
-- no-shared-merge-tree: the test is about another table engine.
-- no-replicated-database: the name of the replica of the table is fixed.

-- A table with a setting that the engine does not support is not loaded.
-- So such a setting is rejected not only when a table is created, but also when the settings of a table are changed:
-- otherwise the table could not be attached again.

SET enable_simple_replicated_merge_tree = 1;

DROP TABLE IF EXISTS t_unsupported_settings SYNC;

CREATE TABLE t_unsupported_settings (k UInt64)
ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t_unsupported_settings', 'r1')
ORDER BY k SETTINGS refresh_parts_interval = 1; -- { serverError NOT_IMPLEMENTED }

CREATE TABLE t_unsupported_settings (k UInt64)
ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t_unsupported_settings', 'r1')
ORDER BY k;

INSERT INTO t_unsupported_settings VALUES (1);

ALTER TABLE t_unsupported_settings MODIFY SETTING refresh_parts_interval = 1; -- { serverError NOT_IMPLEMENTED }
ALTER TABLE t_unsupported_settings MODIFY SETTING allow_remote_fs_zero_copy_replication = 1; -- { serverError NOT_IMPLEMENTED }
ALTER TABLE t_unsupported_settings MODIFY SETTING table_readonly = 1; -- { serverError NOT_IMPLEMENTED }

-- The values that leave these settings turned off are accepted, as well as the other settings.
ALTER TABLE t_unsupported_settings MODIFY SETTING refresh_parts_interval = 0, old_parts_lifetime = 100;
ALTER TABLE t_unsupported_settings RESET SETTING refresh_parts_interval;

DETACH TABLE t_unsupported_settings SYNC;
ATTACH TABLE t_unsupported_settings;

SELECT * FROM t_unsupported_settings;

DROP TABLE t_unsupported_settings SYNC;
