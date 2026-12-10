-- Tags: no-fasttest
-- no-fasttest: needs the Azure and data lake table functions

-- In an `abfss` location the part before '@' is the container, so it is shown.
SELECT explain FROM (EXPLAIN AST SELECT 1 FROM icebergAzure('abfss://mycontainer@myaccount.dfs.core.windows.net/path/t')) WHERE explain LIKE '%Literal \'%';
SELECT explain FROM (EXPLAIN AST SELECT 1 FROM deltaLakeAzure('abfs://mycontainer@myaccount.dfs.core.windows.net/path/t')) WHERE explain LIKE '%Literal \'%';
SELECT explain FROM (EXPLAIN AST SELECT 1 FROM azureBlobStorage('abfss://mycontainer@myaccount.dfs.core.windows.net/path/t')) WHERE explain LIKE '%Literal \'%';
SELECT explain FROM (EXPLAIN AST SELECT 1 FROM iceberg('abfss://mycontainer@myaccount.dfs.core.windows.net/path/t')) WHERE explain LIKE '%Literal \'%';
EXPLAIN AST CREATE TABLE t (x Int32) ENGINE = Iceberg('abfss://mycontainer@myaccount.dfs.core.windows.net/path/t');
EXPLAIN AST CREATE TABLE t (x Int32) ENGINE = IcebergAzure('abfss://mycontainer@myaccount.dfs.core.windows.net/path/t');

-- A user and a key before '@' are still hidden, and so is a shared access signature.
SELECT explain FROM (EXPLAIN AST SELECT 1 FROM iceberg('abfss://user:key@myaccount.dfs.core.windows.net/path/t')) WHERE explain LIKE '%Literal \'%';
SELECT explain FROM (EXPLAIN AST SELECT 1 FROM icebergAzure('abfss://user:key@myaccount.dfs.core.windows.net/path/t')) WHERE explain LIKE '%Literal \'%';
SELECT explain FROM (EXPLAIN AST SELECT 1 FROM icebergAzure('abfss://mycontainer@myaccount.dfs.core.windows.net/path/t?sig=secret')) WHERE explain LIKE '%Literal \'%';
SELECT explain FROM (EXPLAIN AST SELECT 1 FROM url('https://mycontainer@myaccount.blob.core.windows.net/path/t')) WHERE explain LIKE '%Literal \'%';
