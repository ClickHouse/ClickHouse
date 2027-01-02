-- `ALTER TABLE ... ADD STATISTICS` without `TYPE` uses the effective `auto_statistics_types` of the table.

SET allow_statistics = 1;

SELECT '--- Only the types supported by each named column are added ---';
-- The setting is specified because the test runner randomizes its default.
CREATE TABLE t_types (id UInt64, s String, arr Array(String), untouched UInt64, alias_col UInt64 ALIAS id + 1) ENGINE = MergeTree ORDER BY id SETTINGS auto_statistics_types = 'basic, uniq_v2';
ALTER TABLE t_types ADD STATISTICS alias_col; -- { serverError ILLEGAL_STATISTICS }
ALTER TABLE t_types ADD STATISTICS id, s, arr;
SELECT name, statistics FROM system.columns WHERE database = currentDatabase() AND table = 't_types' ORDER BY name;

SELECT '--- The added statistics are explicit, they stay when automatic statistics are disabled ---';
ALTER TABLE t_types MODIFY SETTING auto_statistics_types = '';
SELECT name, statistics FROM system.columns WHERE database = currentDatabase() AND table = 't_types' ORDER BY name;
ALTER TABLE t_types ADD STATISTICS untouched; -- { serverError ILLEGAL_STATISTICS }

SELECT '--- Types from the table settings ---';
CREATE TABLE t_custom (id UInt64, f Float64 STATISTICS(basic), s String) ENGINE = MergeTree ORDER BY id SETTINGS auto_statistics_types = 'basic, tdigest';
ALTER TABLE t_custom ADD STATISTICS f; -- { serverError ILLEGAL_STATISTICS }
ALTER TABLE t_custom ADD STATISTICS IF NOT EXISTS f;
SELECT name, statistics FROM system.columns WHERE database = currentDatabase() AND table = 't_custom' ORDER BY name;

SELECT '--- No column is changed if one of them supports none of the types ---';
ALTER TABLE t_custom MODIFY SETTING auto_statistics_types = 'tdigest';
ALTER TABLE t_custom ADD STATISTICS id, s; -- { serverError ILLEGAL_STATISTICS }
SELECT name, statistics FROM system.columns WHERE database = currentDatabase() AND table = 't_custom' ORDER BY name;

SELECT '--- Several commands in one ALTER ---';
ALTER TABLE t_custom (ADD STATISTICS id), (DROP STATISTICS id);
-- The types are resolved before the `ALTER`, so the same query cannot add the column or change the setting first.
ALTER TABLE t_custom (ADD COLUMN new_col UInt64), (ADD STATISTICS new_col); -- { serverError ILLEGAL_STATISTICS }
ALTER TABLE t_custom (MODIFY SETTING auto_statistics_types = 'basic'), (ADD STATISTICS id); -- { serverError NOT_IMPLEMENTED }
ALTER TABLE t_custom (RESET SETTING auto_statistics_types), (ADD STATISTICS id); -- { serverError NOT_IMPLEMENTED }
SELECT name, statistics FROM system.columns WHERE database = currentDatabase() AND table = 't_custom' ORDER BY name;

SELECT '--- Together with a text index with a preprocessor, which makes the permission check apply all the commands first ---';
ALTER TABLE t_custom
    (ADD STATISTICS id),
    (DROP STATISTICS f),
    (MODIFY COLUMN f String),
    (ADD INDEX idx s TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = lower(s)));
SELECT name, type, statistics FROM system.columns WHERE database = currentDatabase() AND table = 't_custom' ORDER BY name;

CREATE TABLE t_alias ENGINE = Alias('t_custom');
ALTER TABLE t_alias ADD STATISTICS s; -- { serverError NOT_IMPLEMENTED }
ALTER TABLE t_alias ADD STATISTICS s TYPE basic;
SELECT name, statistics FROM system.columns WHERE database = currentDatabase() AND table = 't_custom' AND name = 's';

-- `TYPE` is optional only for `ADD STATISTICS`, and its list cannot be empty.
ALTER TABLE t_custom MODIFY STATISTICS id; -- { clientError SYNTAX_ERROR }
ALTER TABLE t_custom ADD STATISTICS id TYPE; -- { clientError SYNTAX_ERROR }

CREATE TABLE t_memory (id UInt64) ENGINE = Memory;
ALTER TABLE t_memory ADD STATISTICS id; -- { serverError NOT_IMPLEMENTED }
