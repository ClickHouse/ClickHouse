-- Tags: zookeeper, no-parallel, no-fasttest, no-replicated-database
-- Tag no-parallel, no-fasttest: uses a failpoint, which affects the whole server.
-- Tag no-replicated-database: the durable metadata commit lives in ZooKeeper there and follows a different path.

-- A settings `ALTER` whose `changeSettings` throws after it has published the new settings must restore
-- the old ones: otherwise `persist_mutation_author` stays enabled in memory although the query returned an
-- exception, and later mutations write entries in a format the durable metadata does not announce.

DROP TABLE IF EXISTS t_change_settings_throw;
DROP TABLE IF EXISTS t_change_settings_throw_replicated;

CREATE TABLE t_change_settings_throw (id UInt64, value String) ENGINE = MergeTree ORDER BY id;
CREATE TABLE t_change_settings_throw_replicated (id UInt64, value String)
ENGINE = ReplicatedMergeTree('/clickhouse/{database}/t_change_settings_throw_replicated', '1') ORDER BY id;

INSERT INTO t_change_settings_throw VALUES (1, 'a');
INSERT INTO t_change_settings_throw_replicated VALUES (1, 'a');

SELECT '-- MergeTree';
SYSTEM ENABLE FAILPOINT merge_tree_change_settings_throw_after_publish;
ALTER TABLE t_change_settings_throw MODIFY SETTING persist_mutation_author = 1; -- { serverError FAULT_INJECTED }
SYSTEM DISABLE FAILPOINT merge_tree_change_settings_throw_after_publish;
ALTER TABLE t_change_settings_throw UPDATE value = 'b' WHERE id = 1 SETTINGS mutations_sync = 1;
SELECT author = '' FROM system.mutations WHERE database = currentDatabase() AND table = 't_change_settings_throw' ORDER BY mutation_id;

SELECT '-- ReplicatedMergeTree, settings only';
SYSTEM ENABLE FAILPOINT merge_tree_change_settings_throw_after_publish;
ALTER TABLE t_change_settings_throw_replicated MODIFY SETTING persist_mutation_author = 1; -- { serverError FAULT_INJECTED }
SYSTEM DISABLE FAILPOINT merge_tree_change_settings_throw_after_publish;
ALTER TABLE t_change_settings_throw_replicated UPDATE value = 'b' WHERE id = 1 SETTINGS mutations_sync = 1;
SELECT author = '' FROM system.mutations WHERE database = currentDatabase() AND table = 't_change_settings_throw_replicated' ORDER BY mutation_id;

SELECT '-- ReplicatedMergeTree, settings and comment';
SYSTEM ENABLE FAILPOINT merge_tree_change_settings_throw_after_publish;
ALTER TABLE t_change_settings_throw_replicated MODIFY COMMENT 'c', MODIFY SETTING persist_mutation_author = 1; -- { serverError FAULT_INJECTED }
SYSTEM DISABLE FAILPOINT merge_tree_change_settings_throw_after_publish;
ALTER TABLE t_change_settings_throw_replicated UPDATE value = 'c' WHERE id = 1 SETTINGS mutations_sync = 1;
SELECT author = '' FROM system.mutations WHERE database = currentDatabase() AND table = 't_change_settings_throw_replicated' ORDER BY mutation_id;
SELECT comment FROM system.tables WHERE database = currentDatabase() AND name = 't_change_settings_throw_replicated';

-- Without the injected failure the setting is applied and the author is recorded.
ALTER TABLE t_change_settings_throw_replicated MODIFY SETTING persist_mutation_author = 1;
ALTER TABLE t_change_settings_throw_replicated UPDATE value = 'd' WHERE id = 1 SETTINGS mutations_sync = 1;
SELECT author = currentUser() FROM system.mutations WHERE database = currentDatabase() AND table = 't_change_settings_throw_replicated' ORDER BY mutation_id DESC LIMIT 1;

DROP TABLE t_change_settings_throw;
DROP TABLE t_change_settings_throw_replicated;
