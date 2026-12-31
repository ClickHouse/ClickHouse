-- Secret values in the `SETTINGS` of a dictionary are hidden like in the `SETTINGS` of a query.

DROP DICTIONARY IF EXISTS d1;
DROP DICTIONARY IF EXISTS d2;
DROP TABLE IF EXISTS src;

CREATE TABLE src (k UInt64, v String) ENGINE = MergeTree ORDER BY k;

CREATE DICTIONARY d1 (k UInt64, v String) PRIMARY KEY k
SOURCE(CLICKHOUSE(TABLE 'src' PASSWORD 'SEKRIT_SOURCE')) LAYOUT(FLAT()) LIFETIME(0)
SETTINGS(max_threads = 1, format_avro_schema_registry_url = 'http://user:SEKRIT_URL@host/', s3_base = 'user:SEKRIT_BASE@host');

CREATE DICTIONARY d2 (k UInt64, v String) PRIMARY KEY k
SOURCE(CLICKHOUSE(TABLE 'src')) LAYOUT(FLAT()) LIFETIME(0)
SETTINGS(s3_base = 'user:SEKRIT_ONLY@host');

SHOW CREATE DICTIONARY d1 FORMAT TSVRaw;
SHOW CREATE DICTIONARY d2 FORMAT TSVRaw;

SELECT 'system.tables', name, position(create_table_query, 'SEKRIT') = 0, position(create_table_query, 's3_base = \'[HIDDEN]\'') > 0
FROM system.tables WHERE database = currentDatabase() AND name IN ('d1', 'd2') ORDER BY name;

SYSTEM FLUSH LOGS query_log;

-- `s3_base` has no scheme here, because the password of a full URL is hidden in any logged text.
SELECT 'system.query_log', extract(query, 'CREATE DICTIONARY (\\w+)') AS name, position(query, 'SEKRIT') = 0, position(query, 's3_base = \'[HIDDEN]\'') > 0
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND is_initial_query AND type = 'QueryFinish'
    AND query LIKE 'CREATE DICTIONARY%'
ORDER BY name;

DROP DICTIONARY d1;
DROP DICTIONARY d2;
DROP TABLE src;
