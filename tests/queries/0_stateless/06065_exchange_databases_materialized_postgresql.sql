-- Tags: no-fasttest
-- no-fasttest: depends on libpq

SET enable_database_materialized_postgresql = 1;

DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};
DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_2:Identifier};
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = MaterializedPostgreSQL('127.0.0.1:1', 'db', 'user', '');
CREATE DATABASE {CLICKHOUSE_DATABASE_2:Identifier} ENGINE = MaterializedPostgreSQL('127.0.0.1:1', 'db', 'user', '');

EXCHANGE DATABASES {CLICKHOUSE_DATABASE_1:Identifier} AND {CLICKHOUSE_DATABASE_2:Identifier}; -- { serverError NOT_IMPLEMENTED }

DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
DROP DATABASE {CLICKHOUSE_DATABASE_2:Identifier};
