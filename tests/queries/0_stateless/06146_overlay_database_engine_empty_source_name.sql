-- The `Overlay` database engine rejects an empty name of a source database.

SET enable_database_overlay = 1;

CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Overlay(''); -- { serverError BAD_ARGUMENTS }
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Overlay(currentDatabase(), ''); -- { serverError BAD_ARGUMENTS }
ATTACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Overlay(''); -- { serverError BAD_ARGUMENTS }
SELECT count() FROM system.databases WHERE name = {CLICKHOUSE_DATABASE_1:String};
