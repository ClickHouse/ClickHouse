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

-- A definition can state the setting under each of its names, and the last of them is in effect.
-- Writing it then leaves one entry behind, and resetting it leaves none.
DROP TABLE t_either_name;
CREATE TABLE t_either_name (a UInt64) ENGINE = MergeTree ORDER BY a
SETTINGS object_shared_data_serialization_version_for_zero_level_parts = 'advanced', object_shared_data_serialization_version_for_small_parts = 'map';
SELECT * FROM v_stored_setting;
ALTER TABLE t_either_name MODIFY SETTING object_shared_data_serialization_version_for_small_parts = 'advanced';
SELECT * FROM v_stored_setting;

DROP TABLE t_either_name;
CREATE TABLE t_either_name (a UInt64) ENGINE = MergeTree ORDER BY a
SETTINGS object_shared_data_serialization_version_for_zero_level_parts = 'advanced', object_shared_data_serialization_version_for_small_parts = 'map';
ALTER TABLE t_either_name RESET SETTING object_shared_data_serialization_version_for_zero_level_parts;
SELECT * FROM v_stored_setting;

DROP VIEW v_stored_setting;
DROP TABLE t_either_name;
