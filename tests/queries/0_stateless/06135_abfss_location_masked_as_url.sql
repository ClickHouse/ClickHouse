-- Tags: no-fasttest
-- no-fasttest: needs the Azure and data lake table functions

-- An `abfss` location is masked as a URL: only the part before '@' is hidden, not the whole argument.
SELECT explain FROM (EXPLAIN AST SELECT 1 FROM icebergAzure('abfss://mycontainer@myaccount.dfs.core.windows.net/path/t')) WHERE explain LIKE '%Literal \'%';
SELECT explain FROM (EXPLAIN AST SELECT 1 FROM deltaLakeAzure('abfs://mycontainer@myaccount.dfs.core.windows.net/path/t')) WHERE explain LIKE '%Literal \'%';
SELECT explain FROM (EXPLAIN AST SELECT 1 FROM azureBlobStorage('abfss://mycontainer@myaccount.dfs.core.windows.net/path/t')) WHERE explain LIKE '%Literal \'%';
SELECT explain FROM (EXPLAIN AST SELECT 1 FROM iceberg('abfss://mycontainer@myaccount.dfs.core.windows.net/path/t')) WHERE explain LIKE '%Literal \'%';
SELECT explain FROM (EXPLAIN AST SELECT 1 FROM icebergAzure('abfss://mycontainer@myaccount.dfs.core.windows.net/path/t?sig=secret')) WHERE explain LIKE '%Literal \'%';
EXPLAIN AST CREATE TABLE t (x Int32) ENGINE = IcebergAzure('abfss://mycontainer@myaccount.dfs.core.windows.net/path/t');

-- Azure reads a value with ';' as a connection string, so its account key stays hidden.
DROP VIEW IF EXISTS view_with_connection_string;
CREATE VIEW view_with_connection_string (x UInt8) AS SELECT toUInt8(1) AS x FROM azureBlobStorage('abfss://mycontainer@myaccount.dfs.core.windows.net/path=ignored;AccountName=myaccount;AccountKey=secret_account_key', 'mycontainer', 'path');
SELECT countIf(create_table_query LIKE '%secret_account_key%') FROM system.tables WHERE database = currentDatabase() AND name = 'view_with_connection_string';
DROP VIEW view_with_connection_string;
