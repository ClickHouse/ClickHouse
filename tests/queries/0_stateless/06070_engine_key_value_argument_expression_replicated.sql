-- Tags: zookeeper, no-fasttest
-- Tag no-fasttest: needs the Elasticsearch and BigQuery table engines

-- In a Replicated database every replica runs the CREATE in its own context (its database name, clock and server), and Keeper
-- keeps the definition of the initiator, which a new replica starts from. So a `key = value` argument stays as written there.

DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier} SYNC;
DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_2:Identifier} SYNC;
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Replicated('/test/' || currentDatabase() || '/rdb', 's1', 'r1');

SET distributed_ddl_output_mode = 'none';
SET use_hive_partitioning = 1, enable_elasticsearch = 1;

CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t_es_macro (d JSON)
    ENGINE = Elasticsearch(url = 'http://127.0.0.1:1', index = concat('v_', getMacro('replica')));
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t_bigquery_host (x Int64)
    ENGINE = BigQuery(project = 'p', dataset = 'd', table = hostName(), access_token = 'tok');
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t_es (d JSON)
    ENGINE = Elasticsearch(url = 'http://127.0.0.1:1', index = concat('i_', currentDatabase()));
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t_bigquery (x Int64)
    ENGINE = BigQuery(project = 'p', dataset = 'd', table = concat('t_', toString(randConstant())), access_token = 'tok');
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t_bigquery_now (x Int64)
    ENGINE = BigQuery(project = 'p', dataset = 'd', table = toString(now64()), access_token = 'tok');
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t_es_setting (d JSON)
    ENGINE = Elasticsearch(url = 'http://127.0.0.1:1', index = if(getSetting('use_hive_partitioning'), 'a', 'b'));

SELECT name, extract(value, 'ENGINE = [^\n]*') FROM system.zookeeper WHERE path = '/test/' || currentDatabase() || '/rdb/metadata' ORDER BY name;

-- A new replica. The first one is dropped, because the tables of both would have the same UUID on this server.
CREATE DATABASE {CLICKHOUSE_DATABASE_2:Identifier} ENGINE = Replicated('/test/' || currentDatabase() || '/rdb', 's1', 'r2');
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier} SYNC;
SYSTEM SYNC DATABASE REPLICA {CLICKHOUSE_DATABASE_2:Identifier};
SELECT name, engine_full FROM system.tables WHERE database = currentDatabase() || '_2' ORDER BY name;

DROP DATABASE {CLICKHOUSE_DATABASE_2:Identifier} SYNC;
