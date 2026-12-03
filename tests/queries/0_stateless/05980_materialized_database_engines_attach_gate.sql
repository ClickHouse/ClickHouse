-- The settings which allow the experimental database engines are for `ATTACH DATABASE` with a definition too:
-- when there is no database with this name, such a query makes a new database, as `CREATE DATABASE` does.

SET enable_database_materialized_mysql = 0;
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = MaterializedMySQL('127.0.0.1:1', 'db', 'user', 'password'); -- { serverError UNKNOWN_DATABASE_ENGINE }
ATTACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier} UUID '5b6c1f0e-8a57-4c3e-9d1a-0f2e7c4b9a61' ENGINE = MaterializedMySQL('127.0.0.1:1', 'db', 'user', 'password'); -- { serverError UNKNOWN_DATABASE_ENGINE }

SET enable_database_materialized_postgresql = 0;
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = MaterializedPostgreSQL('127.0.0.1:1', 'db', 'user', 'password'); -- { serverError UNKNOWN_DATABASE_ENGINE }
ATTACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier} UUID '5b6c1f0e-8a57-4c3e-9d1a-0f2e7c4b9a62' ENGINE = MaterializedPostgreSQL('127.0.0.1:1', 'db', 'user', 'password'); -- { serverError UNKNOWN_DATABASE_ENGINE }

SELECT count() FROM system.databases WHERE name = {CLICKHOUSE_DATABASE_1:String};
