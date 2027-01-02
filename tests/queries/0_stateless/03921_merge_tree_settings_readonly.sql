-- Merge tree setting 'index_granularity' is unconditionally read-only (changing it would mean rewriting all parts).
-- There was a bug that the system table wouldn't show it as read-only.
SELECT name, readonly FROM system.merge_tree_settings WHERE name = 'index_granularity';

-- `escape_index_filenames` is read-only too: ALTER can neither change it nor reset it.
SELECT name, readonly FROM system.merge_tree_settings WHERE name = 'escape_index_filenames';

DROP TABLE IF EXISTS t_escape_index_filenames;
-- The default is spelled out, so that RESET SETTING has something to reset.
CREATE TABLE t_escape_index_filenames (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS escape_index_filenames = 1;
ALTER TABLE t_escape_index_filenames MODIFY SETTING escape_index_filenames = 0; -- { serverError READONLY_SETTING }
ALTER TABLE t_escape_index_filenames RESET SETTING escape_index_filenames; -- { serverError READONLY_SETTING }
-- Setting the value the table already has is accepted.
ALTER TABLE t_escape_index_filenames MODIFY SETTING escape_index_filenames = 1;
SELECT engine_full LIKE '%escape_index_filenames = 1%' FROM system.tables WHERE database = currentDatabase() AND name = 't_escape_index_filenames';
DROP TABLE t_escape_index_filenames;

-- A read-only setting repeated in the table definition is checked by its last value, the one in effect.
DROP TABLE IF EXISTS t_repeated_index_granularity;
CREATE TABLE t_repeated_index_granularity (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 4, index_granularity = 8192;
ALTER TABLE t_repeated_index_granularity ADD COLUMN v UInt8;
ALTER TABLE t_repeated_index_granularity MODIFY SETTING index_granularity = 4; -- { serverError READONLY_SETTING }
ALTER TABLE t_repeated_index_granularity MODIFY SETTING index_granularity = 8192;
DROP TABLE t_repeated_index_granularity;
