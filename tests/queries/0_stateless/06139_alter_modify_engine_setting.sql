-- Tags: no-shared-merge-tree
-- ^ no-shared-merge-tree: MODIFY ENGINE is not supported for Replicated/Shared MergeTree yet.

-- ALTER TABLE ... MODIFY ENGINE adds the setting `engine_was_modified` to the definition of the table.
-- The table takes the levels of the parts of its previous engines into account only with this setting,
-- and a server that does not know the setting refuses to load the table instead of trusting these levels.
-- So no other command can change the setting or remove it.

SET allow_experimental_alter_modify_engine = 1;
SET async_insert = 0;
SET optimize_on_insert = 1;
SET optimize_throw_if_noop = 0;

DROP TABLE IF EXISTS t_engine_setting;
DROP TABLE IF EXISTS t_engine_setting_copy;
DROP TABLE IF EXISTS t_engine_setting_same;
DROP TABLE IF EXISTS t_engine_setting_created;
DROP TABLE IF EXISTS t_engine_setting_plain;

CREATE TABLE t_engine_setting (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k;

SELECT 'before', countSubstrings(create_table_query, 'engine_was_modified') FROM system.tables WHERE database = currentDatabase() AND name = 't_engine_setting';

ALTER TABLE t_engine_setting MODIFY ENGINE = ReplacingMergeTree(v);

-- It is in the definition together with the new engine, before the table is loaded with that engine.
SELECT 'pending', countSubstrings(create_table_query, 'engine_was_modified = 1'), countSubstrings(create_table_query, 'ReplacingMergeTree') FROM system.tables WHERE database = currentDatabase() AND name = 't_engine_setting';

ALTER TABLE t_engine_setting MODIFY SETTING engine_was_modified = 0; -- { serverError READONLY_SETTING }
ALTER TABLE t_engine_setting RESET SETTING engine_was_modified; -- { serverError READONLY_SETTING }

DETACH TABLE t_engine_setting;
ATTACH TABLE t_engine_setting;

SELECT 'loaded', countSubstrings(create_table_query, 'engine_was_modified = 1'), engine FROM system.tables WHERE database = currentDatabase() AND name = 't_engine_setting';

ALTER TABLE t_engine_setting MODIFY SETTING engine_was_modified = 0; -- { serverError READONLY_SETTING }
ALTER TABLE t_engine_setting RESET SETTING engine_was_modified; -- { serverError READONLY_SETTING }

-- Neither can the other commands of the ALTER that changes the engine.
-- A Replicated database refuses such an ALTER even earlier, with QUERY_IS_PROHIBITED: it does not allow
-- a command that changes settings together with a command of another kind in one query.
ALTER TABLE t_engine_setting MODIFY ENGINE = SummingMergeTree, MODIFY SETTING engine_was_modified = 0; -- { serverError READONLY_SETTING, QUERY_IS_PROHIBITED }
ALTER TABLE t_engine_setting MODIFY ENGINE = SummingMergeTree, RESET SETTING engine_was_modified; -- { serverError READONLY_SETTING, QUERY_IS_PROHIBITED }
SELECT 'refused', countSubstrings(create_table_query, 'engine_was_modified = 1'), countSubstrings(create_table_query, 'SummingMergeTree') FROM system.tables WHERE database = currentDatabase() AND name = 't_engine_setting';

-- The other settings are changed as usual, and the setting stays.
ALTER TABLE t_engine_setting MODIFY SETTING merge_with_ttl_timeout = 3600;
ALTER TABLE t_engine_setting RESET SETTING merge_with_ttl_timeout;
SELECT 'other settings', countSubstrings(create_table_query, 'engine_was_modified = 1'), countSubstrings(create_table_query, 'merge_with_ttl_timeout') FROM system.tables WHERE database = currentDatabase() AND name = 't_engine_setting';

-- A table whose engine was not changed cannot get the setting from ALTER.
CREATE TABLE t_engine_setting_plain (k UInt64, v UInt64) ENGINE = ReplacingMergeTree(v) ORDER BY k;
ALTER TABLE t_engine_setting_plain MODIFY SETTING engine_was_modified = 1; -- { serverError READONLY_SETTING }
SELECT 'plain', countSubstrings(create_table_query, 'engine_was_modified') FROM system.tables WHERE database = currentDatabase() AND name = 't_engine_setting_plain';

SELECT '-- A copy of the definition';

-- The copy has the setting and no parts of previous engines. The levels of its own merges are trusted,
-- also after it is loaded again.
CREATE TABLE t_engine_setting_copy AS t_engine_setting;
SELECT 'copy', countSubstrings(create_table_query, 'engine_was_modified = 1'), engine FROM system.tables WHERE database = currentDatabase() AND name = 't_engine_setting_copy';

INSERT INTO t_engine_setting_copy VALUES (1, 100);
INSERT INTO t_engine_setting_copy VALUES (1, 200), (2, 300);
OPTIMIZE TABLE t_engine_setting_copy FINAL;
SELECT 'copy, merged', count(), sum(v) FROM t_engine_setting_copy;

DETACH TABLE t_engine_setting_copy;
ATTACH TABLE t_engine_setting_copy;

CREATE TEMPORARY TABLE parts_before AS SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 't_engine_setting_copy' AND active;
OPTIMIZE TABLE t_engine_setting_copy FINAL SETTINGS optimize_skip_merged_partitions = 1;
SELECT 'copy, skipped', (SELECT arraySort(groupArray(name)) FROM system.parts WHERE database = currentDatabase() AND table = 't_engine_setting_copy' AND active) = (SELECT arraySort(groupArray(name)) FROM parts_before);
SELECT 'copy, final', count(), sum(v) FROM t_engine_setting_copy FINAL;

SELECT '-- A table created with the setting';

CREATE TABLE t_engine_setting_created (k UInt64, v UInt64) ENGINE = ReplacingMergeTree(v) ORDER BY k SETTINGS engine_was_modified = 1;
INSERT INTO t_engine_setting_created VALUES (1, 100);
INSERT INTO t_engine_setting_created VALUES (1, 200), (2, 300);
OPTIMIZE TABLE t_engine_setting_created FINAL;
SELECT 'created, merged', count(), sum(v) FROM t_engine_setting_created;

DETACH TABLE t_engine_setting_created;
ATTACH TABLE t_engine_setting_created;

TRUNCATE TABLE parts_before;
INSERT INTO parts_before SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 't_engine_setting_created' AND active;
OPTIMIZE TABLE t_engine_setting_created FINAL SETTINGS optimize_skip_merged_partitions = 1;
SELECT 'created, skipped', (SELECT arraySort(groupArray(name)) FROM system.parts WHERE database = currentDatabase() AND table = 't_engine_setting_created' AND active) = (SELECT arraySort(groupArray(name)) FROM parts_before);
SELECT 'created, final', count(), sum(v) FROM t_engine_setting_created FINAL;

SELECT '-- The same merge semantics';

-- The table gets the setting as well, and the levels of its parts stay trusted: the new engine merges
-- the same way as the previous one.
CREATE TABLE t_engine_setting_same (k UInt64, v UInt64) ENGINE = ReplacingMergeTree(v) ORDER BY k;
INSERT INTO t_engine_setting_same VALUES (1, 100);
INSERT INTO t_engine_setting_same VALUES (1, 200), (2, 300);
OPTIMIZE TABLE t_engine_setting_same FINAL;

ALTER TABLE t_engine_setting_same MODIFY ENGINE = ReplacingMergeTree(v);
DETACH TABLE t_engine_setting_same;
ATTACH TABLE t_engine_setting_same;

SELECT 'same', countSubstrings(create_table_query, 'engine_was_modified = 1') FROM system.tables WHERE database = currentDatabase() AND name = 't_engine_setting_same';

TRUNCATE TABLE parts_before;
INSERT INTO parts_before SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 't_engine_setting_same' AND active;
OPTIMIZE TABLE t_engine_setting_same FINAL SETTINGS optimize_skip_merged_partitions = 1;
SELECT 'same, skipped', (SELECT arraySort(groupArray(name)) FROM system.parts WHERE database = currentDatabase() AND table = 't_engine_setting_same' AND active) = (SELECT arraySort(groupArray(name)) FROM parts_before);
SELECT 'same, final', count(), sum(v) FROM t_engine_setting_same FINAL;

DROP TABLE t_engine_setting;
DROP TABLE t_engine_setting_copy;
DROP TABLE t_engine_setting_same;
DROP TABLE t_engine_setting_created;
DROP TABLE t_engine_setting_plain;
