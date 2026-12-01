-- The `MSSQL` table engine and the `mssql` table function are experimental: they need the `enable_mssql` setting.
-- Nothing listens on the port 1, and the queries do not get as far as connecting.

SELECT * FROM mssql('127.0.0.1:1', 'db', 'table', 'user', 'password'); -- { serverError SUPPORT_IS_DISABLED }
DESCRIBE TABLE mssql('127.0.0.1:1', 'db', 'table', 'user', 'password'); -- { serverError SUPPORT_IS_DISABLED }
CREATE TABLE mssql_experimental (id Int32) ENGINE = MSSQL('127.0.0.1:1', 'db', 'table', 'user', 'password'); -- { serverError SUPPORT_IS_DISABLED }

SET enable_mssql = 1;
CREATE TABLE mssql_experimental (id Int32) ENGINE = MSSQL('127.0.0.1:1', 'db', 'table', 'user', 'password');

-- The setting is for creating a table: a table that exists is attached without it.
SET enable_mssql = 0;
DETACH TABLE mssql_experimental;
ATTACH TABLE mssql_experimental;
SELECT name, engine FROM system.tables WHERE database = currentDatabase() AND name = 'mssql_experimental';

DROP TABLE mssql_experimental;

-- The same for a table that is created from the table function.
CREATE TABLE mssql_experimental (id Int32) AS mssql('127.0.0.1:1', 'db', 'table', 'user', 'password'); -- { serverError SUPPORT_IS_DISABLED }

SET enable_mssql = 1;
CREATE TABLE mssql_experimental (id Int32) AS mssql('127.0.0.1:1', 'db', 'table', 'user', 'password');

SET enable_mssql = 0;
DETACH TABLE mssql_experimental;
ATTACH TABLE mssql_experimental;
SELECT name FROM system.tables WHERE database = currentDatabase() AND name = 'mssql_experimental';

DROP TABLE mssql_experimental;
