SET allow_statistics = 1;
SET allow_introspection_functions = 0;

-- The alias target must inherit defaults, rather than carry a table override.
CREATE TABLE t_optional_alias_target (n UInt64, s String) ENGINE = MergeTree ORDER BY n;
CREATE TABLE t_optional_alias_control (n UInt64) ENGINE = MergeTree ORDER BY n;
CREATE TABLE t_optional_alias_chain ENGINE = Alias('t_optional_alias');
CREATE TABLE t_optional_alias ENGINE = Alias('t_optional_alias_target');

ALTER TABLE t_optional_alias ADD STATISTICS n,
    ADD INDEX idx_optional_alias(s) TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = lower(s)) GRANULARITY 1;
ALTER TABLE t_optional_alias_chain ADD STATISTICS IF NOT EXISTS n,
    ADD INDEX idx_optional_chain(s) TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = lower(s)) GRANULARITY 1;
ALTER TABLE t_optional_alias_chain ADD STATISTICS s,
    ADD INDEX idx_optional_denied(s) TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = demangle(s)) GRANULARITY 1; -- { serverError FUNCTION_NOT_ALLOWED }

ALTER TABLE t_optional_alias_target MODIFY SETTING auto_statistics_types = '';
SELECT 'alias defaults', statistics =
    (SELECT replaceAll(statistics, '(auto)', '') FROM system.columns
     WHERE database = currentDatabase() AND table = 't_optional_alias_control' AND name = 'n')
FROM system.columns WHERE database = currentDatabase() AND table = 't_optional_alias_target' AND name = 'n';
SELECT 'alias untouched', empty(statistics) FROM system.columns
WHERE database = currentDatabase() AND table = 't_optional_alias_target' AND name = 's';
SELECT 'alias indices', count() FROM system.data_skipping_indices
WHERE database = currentDatabase() AND table = 't_optional_alias_target'
    AND name IN ('idx_optional_alias', 'idx_optional_chain', 'idx_optional_denied');

DROP TABLE t_optional_alias_chain;
DROP TABLE t_optional_alias;
DROP TABLE t_optional_alias_control;
DROP TABLE t_optional_alias_target;

-- Command boundaries must not depend on how identifiers are quoted.
SELECT JSONLength(parseQueryToJSON(query), 'command_list', 'children') = commands
    AND parseQueryToJSON(formatQueryFromJSON(parseQueryToJSON(query))) = parseQueryToJSON(query)
FROM values('query String, commands UInt8',
    ('ALTER TABLE t ADD STATISTICS a, UPDATE b = 1 WHERE 1', 2),
    ('ALTER TABLE t ADD STATISTICS a, UPDATE `b` = 1 WHERE 1', 2),
    ('ALTER TABLE t ADD STATISTICS a, UPDATE "b" = 1 WHERE 1', 2),
    ('ALTER TABLE t ADD STATISTICS a, ADD COLUMN `b` UInt64', 2),
    ('ALTER TABLE t ADD STATISTICS a, FREEZE', 2),
    ('ALTER TABLE t ADD STATISTICS a, FREEZE FORMAT Null', 2),
    ('ALTER TABLE t (ADD STATISTICS a), (UPDATE `b` = 1 WHERE 1)', 2),
    ('ALTER TABLE t (ADD STATISTICS a), (FREEZE)', 2),
    ('ALTER TABLE t ADD STATISTICS a, `FREEZE`', 1),
    ('ALTER TABLE t (ADD STATISTICS a, FREEZE, b)', 1),
    ('ALTER TABLE t ADD STATISTICS a, FREEZE, b TYPE tdigest', 1),
    ('ALTER TABLE t ADD STATISTICS a, ADD', 1),
    ('ALTER TABLE t ADD STATISTICS a, ADD STATISTICS b, ADD STATISTICS c', 3));
