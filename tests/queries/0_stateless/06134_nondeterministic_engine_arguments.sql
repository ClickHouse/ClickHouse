-- Tags: no-fasttest, no-replicated-database
-- no-fasttest: the S3 engine
-- no-replicated-database: DETACH TABLE is not allowed in a Replicated database

-- A value that would be evaluated again on every load (#136198) or stored with its value (#139598, #139599).
CREATE TABLE t_kv (p UInt8, x UInt8) ENGINE = S3('http://127.0.0.1:1/test/{_partition_id}.json', 'NOSIGN', 'JSONEachRow', partition_strategy = if(getSetting('use_hive_partitioning'), 'wildcard', 'none')) PARTITION BY p; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_pos (x UInt8) ENGINE = S3('http://127.0.0.1:1/test/a.csv', 'key_id', getMacro('replica'), 'CSV'); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_extra (x UInt8) ENGINE = S3('http://127.0.0.1:1/test/a.csv', 'NOSIGN', 'CSV', extra_credentials(external_id = toString(getServerSetting('max_thread_pool_size')))); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_headers (x UInt8) ENGINE = URL('http://127.0.0.1:1/a.csv', CSV, headers('X-Time' = toString(now()))); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_subquery_now (x UInt8) ENGINE = URL((SELECT concat('http://127.0.0.1:1/', toString(today()))), CSV); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_subquery_any (x UInt8) ENGINE = URL((SELECT any(c) FROM (SELECT 'http://127.0.0.1:1/a.csv' AS c)), CSV); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_remote_table (x UInt8) ENGINE = Remote('127.0.0.1', currentDatabase(), getMacro('replica')); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_remote_nc (x UInt8) ENGINE = Remote(remote2, database = 'default', user = 'default', concat('pass', 'word') = getMacro('replica')); -- { serverError BAD_ARGUMENTS }
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = S3(concat('http://127.0.0.1:1/', toString(today()))); -- { serverError BAD_ARGUMENTS }

-- An inner engine is checked before the first inner table is created.
SET allow_experimental_time_series_table = 1;
CREATE TABLE t_time_series ENGINE = TimeSeries METRIC FAMILIES ENGINE = ReplicatedMergeTree(concat('/clickhouse/tables/', currentDatabase(), '/', toString(today())), 'r') ORDER BY metric_family; -- { serverError BAD_ARGUMENTS }
SELECT count() FROM system.tables WHERE database = currentDatabase() AND name LIKE '.inner%';

-- Allowed: `currentDatabase`, a subquery without such a function, a table function in it, and the arguments that are expressions or queries by design.
CREATE TABLE t_local (x UInt8) ENGINE = Memory;
CREATE TABLE t_merge (x UInt8) ENGINE = Merge(currentDatabase(), '^t_local$');
CREATE TABLE t_subquery (x UInt8) ENGINE = URL((SELECT 'http://127.0.0.1:1/a.csv'), CSV);
INSERT INTO FUNCTION file(currentDatabase() || '_url.txt', 'LineAsString') SELECT 'http://127.0.0.1:1/a.csv' SETTINGS engine_file_truncate_on_insert = 1;
CREATE TABLE t_table_function (x UInt8) ENGINE = URL((SELECT line FROM file(currentDatabase() || '_url.txt', 'LineAsString')), CSV);
CREATE TABLE t_distributed (x UInt8) ENGINE = Distributed(test_shard_localhost, currentDatabase(), t_local, rand());
CREATE TABLE t_remote (x UInt8) ENGINE = Remote('127.0.0.1', currentDatabase(), t_local, rand());
CREATE TABLE t_remote_nc_key (x UInt8) ENGINE = Remote(remote2, sharding_key = rand());
CREATE TABLE t_executable (x UInt8) ENGINE = Executable('no_such_script.py', TabSeparated, (SELECT now()));
CREATE TABLE t_mysql (x UInt8) ENGINE = MySQL('127.0.0.1:1', 'db', (SELECT x FROM t WHERE d < now()), 'user', 'password');

-- `compatibility` with an earlier version and the setting allow it, as before. `compatibility` does not change a setting that was set.
SET compatibility = '26.11';
CREATE TABLE t_compatibility (x UInt8) ENGINE = URL(concat('http://127.0.0.1:1/', toString(getSetting('max_threads'))), CSV);
SET compatibility = '';
SET allow_nondeterministic_engine_arguments = 1;
CREATE TABLE t_kv_allowed (p UInt8, x UInt8) ENGINE = S3('http://127.0.0.1:1/test/{_partition_id}.json', 'NOSIGN', 'JSONEachRow', partition_strategy = if(getSetting('use_hive_partitioning'), 'wildcard', 'none')) PARTITION BY p;
SET allow_nondeterministic_engine_arguments = 0;

-- A stored definition keeps loading.
DETACH TABLE t_kv_allowed;
ATTACH TABLE t_kv_allowed;
SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = 't_kv_allowed';

-- A backup is user input: RESTORE checks it like CREATE.
BACKUP TABLE t_kv_allowed TO Memory('b') FORMAT Null;
DROP TABLE t_kv_allowed;
RESTORE TABLE t_kv_allowed FROM Memory('b') FORMAT Null; -- { serverError BAD_ARGUMENTS }
RESTORE TABLE t_kv_allowed FROM Memory('b') SETTINGS allow_nondeterministic_engine_arguments = 1 FORMAT Null;
SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = 't_kv_allowed';

DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};
