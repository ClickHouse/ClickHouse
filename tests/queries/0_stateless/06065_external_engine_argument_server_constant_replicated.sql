-- Tags: zookeeper, no-fasttest
-- Tag no-fasttest: needs the MySQL, PostgreSQL and MongoDB table engines

-- In a Replicated database Keeper keeps the definition of the initiator, which a new replica starts from, while every other
-- replica runs the CREATE itself. An expression with a function that has a value of its own on each server, such as `getMacro`
-- or `hostName()`, stays as written, so that each server evaluates it. Another expression is stored as the value it had.

DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier} SYNC;
DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_2:Identifier} SYNC;
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Replicated('/test/' || currentDatabase() || '/rdb', 's1', 'r1');

SET distributed_ddl_output_mode = 'none';
SET use_hive_partitioning = 1;

CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t_mysql (x UInt8) ENGINE = MySQL(concat(getMacro('replica'), ':3306'), 'd', 't', 'u', 'p');
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t_mysql_query (x UInt8)
    ENGINE = MySQL('127.0.0.1:3306', 'd', query(concat('SELECT x FROM ', hostName())), 'u', 'p');
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t_postgresql (x UInt8) ENGINE = PostgreSQL(concat(hostName(), ':5432'), 'd', 't', 'u', 'p');
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t_mongodb (x UInt8) ENGINE = MongoDB('127.0.0.1:27017', 'd', concat('t_', getMacro('replica')), 'u', 'p');
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t_server_setting (x UInt8) ENGINE = MySQL('127.0.0.1:3306', 'd',
    concat('t_', toString(getServerSetting('max_connections')), '_', toString(getMergeTreeSetting('index_granularity'))), 'u', 'p');
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t_setting (x UInt8)
    ENGINE = MySQL('127.0.0.1:3306', 'd', if(getSetting('use_hive_partitioning'), 'a', 'b'), 'u', 'p');

SELECT name, extract(value, 'ENGINE = [^\n]*') FROM system.zookeeper WHERE path = '/test/' || currentDatabase() || '/rdb/metadata' ORDER BY name;

-- A new replica. The first one is dropped, because the tables of both would have the same UUID on this server.
CREATE DATABASE {CLICKHOUSE_DATABASE_2:Identifier} ENGINE = Replicated('/test/' || currentDatabase() || '/rdb', 's1', 'r2');
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier} SYNC;
SYSTEM SYNC DATABASE REPLICA {CLICKHOUSE_DATABASE_2:Identifier};
SELECT name, engine_full FROM system.tables WHERE database = currentDatabase() || '_2' ORDER BY name;

DROP DATABASE {CLICKHOUSE_DATABASE_2:Identifier} SYNC;
