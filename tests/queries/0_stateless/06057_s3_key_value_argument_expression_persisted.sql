-- Tags: no-fasttest
-- Tag no-fasttest: needs the S3 table engine

-- A key-value engine argument given as an expression is stored as the value it had at CREATE,
-- so ATTACH under other settings does not change the table. https://github.com/ClickHouse/ClickHouse/issues/136198

DROP TABLE IF EXISTS t_kv_expr;
DROP TABLE IF EXISTS t_kv_bool;
DROP TABLE IF EXISTS t_kv_secret;
DROP TABLE IF EXISTS t_kv_ident;

SET use_hive_partitioning = 1;

CREATE TABLE t_kv_expr (p UInt8, x UInt8)
ENGINE = S3('http://localhost:11111/test/{_partition_id}.json', 'NOSIGN', 'JSONEachRow',
    partition_strategy = if(getSetting('use_hive_partitioning'), 'wildcard', 'none'))
PARTITION BY p;

CREATE TABLE t_kv_bool (p UInt8, x UInt8)
ENGINE = S3('http://localhost:11111/test/kv_bool/', 'NOSIGN', 'Parquet', partition_strategy = 'hive',
    partition_columns_in_data_file = getSetting('use_hive_partitioning'))
PARTITION BY p;

CREATE TABLE t_kv_secret (x UInt8)
ENGINE = S3('http://localhost:11111/test/kv_secret.csv', 'CSV', access_key_id = 'test', secret_access_key = concat('test', 'test'));

CREATE TABLE t_kv_ident (p UInt8, x UInt8)
ENGINE = S3('http://localhost:11111/test/{_partition_id}.csv', 'NOSIGN', 'CSV', partition_strategy = wildcard)
PARTITION BY p;

DETACH TABLE t_kv_expr;
DETACH TABLE t_kv_bool;
DETACH TABLE t_kv_secret;
DETACH TABLE t_kv_ident;

SET use_hive_partitioning = 0;

ATTACH TABLE t_kv_expr;
ATTACH TABLE t_kv_bool;
ATTACH TABLE t_kv_secret;
ATTACH TABLE t_kv_ident;

SELECT name, partition_key FROM system.tables WHERE database = currentDatabase() AND name = 't_kv_expr';
SHOW CREATE TABLE t_kv_expr;
SHOW CREATE TABLE t_kv_bool;
SHOW CREATE TABLE t_kv_secret;
SHOW CREATE TABLE t_kv_ident;

DROP TABLE t_kv_expr;
DROP TABLE t_kv_bool;
DROP TABLE t_kv_secret;
DROP TABLE t_kv_ident;
