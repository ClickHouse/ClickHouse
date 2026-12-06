-- Tags: no-fasttest
-- depends on libpq

-- A repeated setting must not leave a stale trailing value in the stored definition:
-- the last occurrence wins on load, so the definition must stay loadable after `DETACH` and `ATTACH`.
-- No PostgreSQL instance is needed, the connection is established in the background.

SET enable_database_materialized_postgresql = 1;
-- `DROP DATABASE` fails to drop the replication slot on the unreachable server and logs an error about it.
SET send_logs_level = 'fatal';

CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier}
ENGINE = MaterializedPostgreSQL('127.0.0.1:1', 'postgres', 'postgres', 'postgres')
SETTINGS materialized_postgresql_use_unique_replication_consumer_identifier = 1,
         materialized_postgresql_unique_replication_consumer_server_uuid = '',
         materialized_postgresql_unique_replication_consumer_server_uuid = 'invalid';

SELECT countSubstrings(engine_full, 'materialized_postgresql_unique_replication_consumer_server_uuid'),
       position(engine_full, 'invalid') = 0
FROM system.databases WHERE name = {CLICKHOUSE_DATABASE_1:String};

DETACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
ATTACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};

SELECT countSubstrings(engine_full, 'materialized_postgresql_unique_replication_consumer_server_uuid'),
       position(engine_full, 'invalid') = 0
FROM system.databases WHERE name = {CLICKHOUSE_DATABASE_1:String};

DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
