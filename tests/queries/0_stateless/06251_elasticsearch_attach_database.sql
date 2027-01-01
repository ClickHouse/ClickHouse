SET enable_elasticsearch = 1;

DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Atomic;
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.es ENGINE = Elasticsearch('http://localhost:1', 'idx');

DETACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
ATTACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};

SELECT name, engine FROM system.tables WHERE database = currentDatabase() || '_1';

DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
