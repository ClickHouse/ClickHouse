-- Tags: no-random-merge-tree-settings
-- Tag no-random-merge-tree-settings: the randomizer states this very setting, on top of what the test states

-- `object_shared_data_serialization_version_for_zero_level_parts` and `object_shared_data_serialization_version_for_small_parts` are two names of one
-- setting, so a table holds one entry for it whichever name states it.

DROP TABLE IF EXISTS t_either_name;
CREATE TABLE t_either_name (a UInt64) ENGINE = MergeTree ORDER BY a
SETTINGS object_shared_data_serialization_version_for_zero_level_parts = 'advanced';

-- Only the entries for this setting, so that settings the server states of its own do not show up here
CREATE VIEW v_stored_setting AS
SELECT extractAll(engine_full, 'object_shared_data_serialization_version_for_(?:zero_level|small)_parts = .\\w+.')
FROM system.tables WHERE database = currentDatabase() AND name = 't_either_name';

-- Writing it under its other name replaces the entry instead of adding a second one
ALTER TABLE t_either_name MODIFY SETTING object_shared_data_serialization_version_for_small_parts = 'map';
SELECT * FROM v_stored_setting;

-- And a reset under either name clears it
ALTER TABLE t_either_name MODIFY SETTING object_shared_data_serialization_version_for_zero_level_parts = 'advanced';
SELECT * FROM v_stored_setting;
ALTER TABLE t_either_name RESET SETTING object_shared_data_serialization_version_for_small_parts;
SELECT * FROM v_stored_setting;

-- A new definition cannot state the setting under both of its names.
-- Older definitions which do are covered by 06415_merge_tree_legacy_definition_setting_under_both_names.
DROP TABLE t_either_name;
CREATE TABLE t_either_name (a UInt64) ENGINE = MergeTree ORDER BY a
SETTINGS object_shared_data_serialization_version_for_zero_level_parts = 'advanced', object_shared_data_serialization_version_for_small_parts = 'map'; -- { serverError BAD_ARGUMENTS }

DROP VIEW v_stored_setting;
