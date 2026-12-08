-- Tags: zookeeper, no-fasttest
-- Tag no-fasttest: needs the S3, Elasticsearch and BigQuery table engines

-- In a Replicated database Keeper keeps the definition of the initiator, which a new replica starts from, while every other
-- replica runs the CREATE itself. An expression with a function that has a value of its own on each server, such as `getMacro`
-- or `hostName()`, stays as written in a `headers(...)` value or a `key = value` argument, so that each server evaluates it.
-- Another expression is stored as the value it had.

DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier} SYNC;
DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_2:Identifier} SYNC;
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Replicated('/test/' || currentDatabase() || '/rdb', 's1', 'r1');

SET distributed_ddl_output_mode = 'none';
SET use_hive_partitioning = 1, enable_elasticsearch = 1;

CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t_url (x UInt8)
    ENGINE = URL('http://127.0.0.1:1/a.csv', 'CSV', headers('X-A' = concat('v_', getMacro('replica'))));
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t_s3 (x UInt8)
    ENGINE = S3('http://localhost:11111/test/06070.csv', 'NOSIGN', 'CSV', headers('X-A' = hostName()));
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t_es (d JSON)
    ENGINE = Elasticsearch(url = 'http://127.0.0.1:1', index = concat('i_', getMacro('replica')));
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t_bigquery (x Int64)
    ENGINE = BigQuery(project = 'p', dataset = 'd', table = concat('t_', hostName()), access_token = 'tok');
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t_server_setting (x UInt8)
    ENGINE = URL('http://127.0.0.1:1/a.csv', 'CSV', headers('X-A' = toString(getServerSetting('max_connections'))));
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t_setting (x UInt8)
    ENGINE = URL('http://127.0.0.1:1/a.csv', 'CSV', headers('X-A' = if(getSetting('use_hive_partitioning'), 'a', 'b')));

SELECT name, extract(value, 'ENGINE = [^\n]*') FROM system.zookeeper WHERE path = '/test/' || currentDatabase() || '/rdb/metadata' ORDER BY name;

-- A new replica. The first one is dropped, because the tables of both would have the same UUID on this server.
CREATE DATABASE {CLICKHOUSE_DATABASE_2:Identifier} ENGINE = Replicated('/test/' || currentDatabase() || '/rdb', 's1', 'r2');
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier} SYNC;
SYSTEM SYNC DATABASE REPLICA {CLICKHOUSE_DATABASE_2:Identifier};
SELECT name, engine_full FROM system.tables WHERE database = currentDatabase() || '_2' ORDER BY name;

DROP DATABASE {CLICKHOUSE_DATABASE_2:Identifier} SYNC;
