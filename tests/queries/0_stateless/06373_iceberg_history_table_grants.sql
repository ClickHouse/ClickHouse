-- Tags: no-fasttest, need-query-parameters
-- Tag no-fasttest: Iceberg requires Avro.
-- Tag need-query-parameters: use the test database name for the user and table paths.

SET allow_insert_into_iceberg = 1, allow_experimental_iceberg_compaction = 0, async_insert = 0;
CREATE TABLE visible_ice (k Int64) ENGINE = IcebergLocal({CLICKHOUSE_DATABASE:String} || '/visible_ice/', 'Parquet');
CREATE TABLE hidden_ice (k Int64) ENGINE = IcebergLocal({CLICKHOUSE_DATABASE:String} || '/hidden_ice/', 'Parquet');
INSERT INTO visible_ice VALUES (1);
INSERT INTO hidden_ice VALUES (2);

DROP USER IF EXISTS {CLICKHOUSE_DATABASE:Identifier};
CREATE USER {CLICKHOUSE_DATABASE:Identifier};
GRANT SELECT ON system.iceberg_files TO {CLICKHOUSE_DATABASE:Identifier};
GRANT SELECT ON system.iceberg_history TO {CLICKHOUSE_DATABASE:Identifier};
GRANT SELECT ON system.iceberg_metadata_log_entries TO {CLICKHOUSE_DATABASE:Identifier};
GRANT SHOW TABLES ON visible_ice TO {CLICKHOUSE_DATABASE:Identifier};

-- All three system tables should show only the table covered by the grant.
EXECUTE AS {CLICKHOUSE_DATABASE:Identifier}
SELECT DISTINCT table FROM system.iceberg_files WHERE database = currentDatabase() ORDER BY table;
EXECUTE AS {CLICKHOUSE_DATABASE:Identifier}
SELECT DISTINCT table FROM system.iceberg_history WHERE database = currentDatabase() ORDER BY table;
EXECUTE AS {CLICKHOUSE_DATABASE:Identifier}
SELECT DISTINCT table FROM system.iceberg_metadata_log_entries WHERE database = currentDatabase() ORDER BY table;

DROP USER {CLICKHOUSE_DATABASE:Identifier};
DROP TABLE visible_ice;
DROP TABLE hidden_ice;
