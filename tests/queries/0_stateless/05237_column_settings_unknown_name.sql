-- A column `SETTINGS` clause has three payloads: `name = value`, `name = DEFAULT` and `param_name = ...`.
-- Only the first one used to reach the name check, so the other two accepted any name and dropped it.
-- `min_compress_block_size` and `max_compress_block_size` are the only names settable per column.

DROP TABLE IF EXISTS t_column_settings_unknown;
DROP TABLE IF EXISTS t_column_settings_ts;
DROP TABLE IF EXISTS t_column_settings_ignored;
DROP TABLE IF EXISTS t_column_settings_compat;

-- CREATE
CREATE TABLE t_column_settings_unknown (x UInt64 SETTINGS (not_a_setting = 1)) ENGINE = MergeTree ORDER BY x; -- { serverError UNKNOWN_SETTING }
CREATE TABLE t_column_settings_unknown (x UInt64 SETTINGS (not_a_setting = DEFAULT)) ENGINE = MergeTree ORDER BY x; -- { serverError UNKNOWN_SETTING }
CREATE TABLE t_column_settings_unknown (x UInt64 SETTINGS (param_not_a_setting = 1)) ENGINE = MergeTree ORDER BY x; -- { serverError UNKNOWN_SETTING }
-- Nothing hoists a settable name out of the prefixed spelling, and the rule is on the name, so any
-- engine that keeps the declaration is screened.
CREATE TABLE t_column_settings_unknown (x UInt64 SETTINGS (param_min_compress_block_size = 1)) ENGINE = MergeTree ORDER BY x; -- { serverError UNKNOWN_SETTING }
CREATE TABLE t_column_settings_unknown (x UInt64 SETTINGS (not_a_setting = DEFAULT)) ENGINE = Log; -- { serverError UNKNOWN_SETTING }

-- TimeSeries keeps its INNER COLUMNS, and screens them before any inner table is created.
SET allow_experimental_time_series_table = 1;
CREATE TABLE t_column_settings_ts ENGINE = TimeSeries TAGS INNER COLUMNS (id UUID SETTINGS (not_a_setting = DEFAULT)); -- { serverError UNKNOWN_SETTING }
SELECT count() FROM system.tables WHERE database = currentDatabase() AND name LIKE '.inner%';

-- TimeSeries regenerates its outer columns, dropping every column clause before any name is checked.
CREATE TABLE t_column_settings_ts (metric_name String SETTINGS (not_a_setting = DEFAULT), tags Map(String, String)) ENGINE = TimeSeries;
SELECT position(create_table_query, 'SETTINGS (') = 0
FROM system.tables WHERE database = currentDatabase() AND name = 't_column_settings_ts';
DROP TABLE t_column_settings_ts;

-- Naming the column distinctly keeps the assertion off the table-level clause, which carries the same
-- two setting names and may hold a randomization-injected entry.
CREATE TABLE t_column_settings_unknown (x UInt64, y UInt64, p Tuple(a UInt64), c_with_settings UInt64 SETTINGS (min_compress_block_size = 100))
ENGINE = MergeTree ORDER BY x;
SELECT create_table_query LIKE '%`c_with_settings` UInt64 SETTINGS (min_compress_block_size = 100)%'
FROM system.tables WHERE database = currentDatabase() AND name = 't_column_settings_unknown';

-- ADD COLUMN
ALTER TABLE t_column_settings_unknown ADD COLUMN a UInt64 SETTINGS (not_a_setting = 1); -- { serverError UNKNOWN_SETTING }
ALTER TABLE t_column_settings_unknown ADD COLUMN a UInt64 SETTINGS (not_a_setting = DEFAULT); -- { serverError UNKNOWN_SETTING }
ALTER TABLE t_column_settings_unknown ADD COLUMN a UInt64 SETTINGS (param_not_a_setting = 1); -- { serverError UNKNOWN_SETTING }

-- MODIFY COLUMN, in each of the three spellings that carry a setting name
ALTER TABLE t_column_settings_unknown MODIFY COLUMN y UInt64 SETTINGS (not_a_setting = 1); -- { serverError UNKNOWN_SETTING }
ALTER TABLE t_column_settings_unknown MODIFY COLUMN y UInt64 SETTINGS (not_a_setting = DEFAULT); -- { serverError UNKNOWN_SETTING }
ALTER TABLE t_column_settings_unknown MODIFY COLUMN y UInt64 SETTINGS (param_not_a_setting = 1); -- { serverError UNKNOWN_SETTING }
ALTER TABLE t_column_settings_unknown MODIFY COLUMN y MODIFY SETTING not_a_setting = 1; -- { serverError UNKNOWN_SETTING }
ALTER TABLE t_column_settings_unknown MODIFY COLUMN y MODIFY SETTING not_a_setting = DEFAULT; -- { serverError UNKNOWN_SETTING }
ALTER TABLE t_column_settings_unknown MODIFY COLUMN y MODIFY SETTING param_not_a_setting = 1; -- { serverError UNKNOWN_SETTING }
ALTER TABLE t_column_settings_unknown MODIFY COLUMN y RESET SETTING not_a_setting; -- { serverError UNKNOWN_SETTING }
-- A subcolumn takes only a CODEC, so it refuses a SETTINGS clause in every spelling.
SET enable_subcolumn_codecs = 1;
ALTER TABLE t_column_settings_unknown MODIFY COLUMN p.a CODEC(ZSTD) SETTINGS (param_not_a_setting = 1); -- { serverError UNKNOWN_SETTING }

-- An ignored IF [NOT] EXISTS command stays a no-op, but one that does take effect is screened even
-- next to an ignored one in the same statement.
ALTER TABLE t_column_settings_unknown ADD COLUMN IF NOT EXISTS x UInt64 SETTINGS (not_a_setting = DEFAULT);
ALTER TABLE t_column_settings_unknown MODIFY COLUMN IF EXISTS nosuch RESET SETTING not_a_setting;
ALTER TABLE t_column_settings_unknown ADD COLUMN z UInt64, ADD COLUMN IF NOT EXISTS z UInt64 SETTINGS (not_a_setting = DEFAULT); -- { serverError UNKNOWN_SETTING }

-- Every reset spelling still resets a settable name.
ALTER TABLE t_column_settings_unknown MODIFY COLUMN c_with_settings UInt64 SETTINGS (min_compress_block_size = DEFAULT);
SELECT create_table_query LIKE '%`c_with_settings` UInt64 SETTINGS%' FROM system.tables WHERE database = currentDatabase() AND name = 't_column_settings_unknown';
ALTER TABLE t_column_settings_unknown MODIFY COLUMN c_with_settings UInt64 SETTINGS (min_compress_block_size = 100);
ALTER TABLE t_column_settings_unknown MODIFY COLUMN c_with_settings MODIFY SETTING min_compress_block_size = DEFAULT;
SELECT create_table_query LIKE '%`c_with_settings` UInt64 SETTINGS%' FROM system.tables WHERE database = currentDatabase() AND name = 't_column_settings_unknown';
ALTER TABLE t_column_settings_unknown MODIFY COLUMN c_with_settings UInt64 SETTINGS (min_compress_block_size = 100);
ALTER TABLE t_column_settings_unknown MODIFY COLUMN c_with_settings RESET SETTING min_compress_block_size;
SELECT create_table_query LIKE '%`c_with_settings` UInt64 SETTINGS%' FROM system.tables WHERE database = currentDatabase() AND name = 't_column_settings_unknown';

-- A short ATTACH replays a stored definition and is not screened.
ALTER TABLE t_column_settings_unknown MODIFY COLUMN c_with_settings UInt64 SETTINGS (max_compress_block_size = 200);
DETACH TABLE t_column_settings_unknown;
ATTACH TABLE t_column_settings_unknown;
SELECT create_table_query LIKE '%`c_with_settings` UInt64 SETTINGS (max_compress_block_size = 200)%'
FROM system.tables WHERE database = currentDatabase() AND name = 't_column_settings_unknown';

DROP TABLE t_column_settings_unknown;

-- `throw_on_unknown_storage_setting = 0`, also through `compatibility`, ignores such a name with a warning,
-- as before. The `name = value` spelling had its own check before and keeps it.
SET throw_on_unknown_storage_setting = 0;
CREATE TABLE t_column_settings_ignored (x UInt64 SETTINGS (not_a_setting = DEFAULT), y UInt64 SETTINGS (param_not_a_setting = 1), p Tuple(a UInt64))
ENGINE = MergeTree ORDER BY x;
ALTER TABLE t_column_settings_ignored ADD COLUMN a UInt64 SETTINGS (not_a_setting = DEFAULT);
ALTER TABLE t_column_settings_ignored MODIFY COLUMN y UInt64 SETTINGS (param_not_a_setting = 1);
ALTER TABLE t_column_settings_ignored MODIFY COLUMN y RESET SETTING not_a_setting;
ALTER TABLE t_column_settings_ignored MODIFY COLUMN p.a CODEC(ZSTD) SETTINGS (param_not_a_setting = 1);
ALTER TABLE t_column_settings_ignored MODIFY COLUMN y UInt64 SETTINGS (not_a_setting = 1); -- { serverError UNKNOWN_SETTING }
SELECT position(create_table_query, 'not_a_setting') = 0, position(create_table_query, '`a` UInt64') > 0,
    position(create_table_query, 'CODEC `p.a` (ZSTD') > 0
FROM system.tables WHERE database = currentDatabase() AND name = 't_column_settings_ignored';
DROP TABLE t_column_settings_ignored;
SET throw_on_unknown_storage_setting = DEFAULT;

-- Each of the five accepted statements above warns, and warns about a name once.
SYSTEM FLUSH LOGS query_log, text_log;
SELECT uniqExact(query_id) >= 5, count() = uniqExact(query_id, message) FROM system.text_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND logger_name = 'MergeTreeColumnSettings'
    AND query_id IN (SELECT query_id FROM system.query_log
        WHERE event_date >= yesterday() AND event_time >= now() - 600 AND current_database = currentDatabase());

SET compatibility = '26.9';
CREATE TABLE t_column_settings_compat (x UInt64 SETTINGS (not_a_setting = DEFAULT)) ENGINE = MergeTree ORDER BY x;
DROP TABLE t_column_settings_compat;
