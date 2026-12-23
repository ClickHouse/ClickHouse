CREATE TABLE t_param_effect (x UInt8) ENGINE = MergeTree ORDER BY x SETTINGS merge_with_ttl_timeout = 3600;
ALTER TABLE t_param_effect MODIFY SETTING param_merge_with_ttl_timeout = 60; -- { clientError SYNTAX_ERROR }
ALTER TABLE t_param_effect MODIFY SETTING merge_with_ttl_timeout = 120, param_unknown = 1; -- { clientError SYNTAX_ERROR }
SELECT extract(create_table_query, 'merge_with_ttl_timeout = ([0-9]+)') FROM system.tables
WHERE database = currentDatabase() AND name = 't_param_effect';
ALTER TABLE t_param_effect MODIFY SETTING merge_with_ttl_timeout = 60;
SELECT extract(create_table_query, 'merge_with_ttl_timeout = ([0-9]+)') FROM system.tables
WHERE database = currentDatabase() AND name = 't_param_effect';
DROP TABLE t_param_effect;
ALTER DATABASE {CLICKHOUSE_DATABASE:Identifier} MODIFY SETTING param_unknown = 1; -- { clientError SYNTAX_ERROR }
SET param_x = 42;
SELECT {x:UInt32};
