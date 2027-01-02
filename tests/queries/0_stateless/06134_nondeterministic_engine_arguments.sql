-- Tags: no-fasttest, no-replicated-database
-- no-fasttest: the S3 engine
-- no-replicated-database: DETACH TABLE is not allowed in a Replicated database

-- Reset the stress test's `compatibility` without setting `allow_nondeterministic_engine_arguments`
-- explicitly, so that `compatibility = '26.11'` below can still enable it.
SET compatibility = '';

-- A value that would be evaluated again on every load (#136198) or stored with its value (#139598, #139599).
CREATE TABLE t_kv (p UInt8, x UInt8) ENGINE = S3('http://127.0.0.1:1/test/{_partition_id}.json', 'NOSIGN', 'JSONEachRow', partition_strategy = if(getSetting('use_hive_partitioning'), 'wildcard', 'none')) PARTITION BY p; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_pos (x UInt8) ENGINE = S3('http://127.0.0.1:1/test/a.csv', 'key_id', getMacro('replica'), 'CSV'); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_extra (x UInt8) ENGINE = S3('http://127.0.0.1:1/test/a.csv', 'NOSIGN', 'CSV', extra_credentials(external_id = toString(getServerSetting('max_thread_pool_size')))); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_headers (x UInt8) ENGINE = URL('http://127.0.0.1:1/a.csv', CSV, headers('X-Time' = toString(now()))); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_niladic (x UInt8) ENGINE = URL(concat('http://127.0.0.1:1/', toString(today)), CSV); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_niladic_comparison (x UInt8) ENGINE = URL(if(today = toDate('2000-01-01'), 'http://127.0.0.1:1/a.csv', 'http://127.0.0.1:1/b.csv'), CSV); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_niladic_array (x UInt8) ENGINE = URL(concat('http://127.0.0.1:1/', toString([today][1])), CSV); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_niladic_after_lambda (x UInt8) ENGINE = URL(concat('http://127.0.0.1:1/', toString(arrayMap(today -> today + 1, [1])), toString(today)), CSV); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_niladic_alias (x UInt8) ENGINE = URL(concat('http://127.0.0.1:1/', toString(today AS today)), CSV); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_niladic_lambda_body (x UInt8) ENGINE = URL(concat('http://127.0.0.1:1/', toString(arrayMap(x -> today, [1]))), CSV); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_niladic_lambda_comparison (x UInt8) ENGINE = URL(concat('http://127.0.0.1:1/', toString(arrayMap(x -> today = toDate('2000-01-01'), [1]))), CSV); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_niladic_nested_comparison (x UInt8) ENGINE = URL(concat('http://127.0.0.1:1/', toString((today = toDate('2000-01-01')) = 0)), CSV); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_niladic_alias_cycle (x UInt8) ENGINE = URL(concat('http://127.0.0.1:1/', toString(((today AS a), (a AS today)))), CSV); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_niladic_lambda_alias (x UInt8) ENGINE = URL(concat('http://127.0.0.1:1/', toString((arrayMap(x -> (toDate('2000-01-01') AS today), [1]), today))), CSV); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_niladic_lambda_call (x UInt8) ENGINE = URL(concat('http://127.0.0.1:1/', toString((arrayMap((x -> x) AS g, [1]), g(today)))), CSV); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_composition (x UInt8) ENGINE = URL(concat('http://127.0.0.1:1/', arrayElement(arrayMap((x -> 'max_threads') | getSetting | toString, [1]), 1)), CSV); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_function_reference (x UInt8) ENGINE = URL(concat('http://127.0.0.1:1/', toString(arrayMap(randConstant, [1]))), CSV); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_subquery (x UInt8) ENGINE = URL((SELECT 'http://127.0.0.1:1/a.csv'), CSV); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_subquery_nested (x UInt8) ENGINE = URL(concat('http://127.0.0.1:1/', (SELECT 'a.csv')), CSV); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_set (x UInt8) ENGINE = Set;
CREATE TABLE t_in_table (x UInt8) ENGINE = URL(concat('http://127.0.0.1:1/', toString(1 IN t_set)), CSV); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_in_table_qualified (x UInt8) ENGINE = URL(concat('http://127.0.0.1:1/', toString(1 IN {CLICKHOUSE_DATABASE:Identifier}.t_set)), CSV); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_in_outer_alias (x UInt8) ENGINE = GenerateRandom(tupleElement(((t_set AS a), arrayCount(t_set -> 1 IN a, [[1]])), 2)); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_in_alias_database (x UInt8) ENGINE = GenerateRandom(tupleElement((tuple(5) AS system, 1 IN system.t_set_06134), 2)); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_remote_table (x UInt8) ENGINE = Remote('127.0.0.1', currentDatabase(), getMacro('replica')); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_remote_nc (x UInt8) ENGINE = Remote(remote2, database = 'default', user = 'default', concat('pass', 'word') = getMacro('replica')); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_replica_name (x UInt8) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_replica_name', toString(today())) ORDER BY x; -- { serverError BAD_ARGUMENTS }
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = S3(concat('http://127.0.0.1:1/', toString(today()))); -- { serverError BAD_ARGUMENTS }

-- The arguments of a table function, before it replaces them with their values (#141003).
CREATE TABLE t_tf_url AS url(concat('http://127.0.0.1:1/', toString(getSetting('max_threads'))), CSV, 'x UInt8'); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_tf_columns (x UInt8) AS url(concat('http://127.0.0.1:1/', toString(today)), CSV); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_tf_composition AS url(concat('http://127.0.0.1:1/', arrayElement(arrayMap((x -> 'max_threads') | getSetting | toString, [1]), 1)), CSV, 'x UInt8'); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_tf_file AS file(concat('06134_', toString(getSetting('max_threads')), '.csv'), CSV, 'x UInt8'); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_tf_values AS values('s String', (SELECT 'a')); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_tf_remote_table (x UInt8) AS remote('127.0.0.1', currentDatabase(), getMacro('replica')); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_tf_executable AS executable(concat('06134_', toString(getSetting('max_threads')), '.sh'), 'TabSeparated', 'x UInt8'); -- { serverError BAD_ARGUMENTS }

-- The argument of `Dictionary` is checked before it is replaced with its value.
CREATE DICTIONARY d_06134 (id UInt64, v String) PRIMARY KEY id SOURCE(NULL()) LAYOUT(FLAT()) LIFETIME(0);
CREATE TABLE t_dictionary (id UInt64, v String) ENGINE = Dictionary(if(getSetting('max_threads') > 0, 'd_06134', '')); -- { serverError BAD_ARGUMENTS }

-- An inner engine is checked before the first inner table is created.
SET allow_experimental_time_series_table = 1;
CREATE TABLE t_time_series ENGINE = TimeSeries METRIC FAMILIES ENGINE = ReplicatedMergeTree(concat('/clickhouse/tables/', currentDatabase(), '/', toString(today())), 'r') ORDER BY metric_family; -- { serverError BAD_ARGUMENTS }
SELECT count() FROM system.tables WHERE database = currentDatabase() AND name LIKE '.inner%';

-- Allowed: `currentDatabase` and the arguments that are expressions or queries by design.
CREATE TABLE t_local (x UInt8) ENGINE = Memory;
CREATE TABLE t_merge (x UInt8) ENGINE = Merge(currentDatabase(), '^t_local$');
CREATE TABLE t_distributed (x UInt8) ENGINE = Distributed(test_shard_localhost, currentDatabase(), t_local, rand());
CREATE TABLE t_remote (x UInt8) ENGINE = Remote('127.0.0.1', currentDatabase(), t_local, rand());
CREATE TABLE t_remote_quoted (x UInt8) ENGINE = Remote('127.0.0.1', `system.one`, rand());
CREATE TABLE t_remote_nc_key (x UInt8) ENGINE = Remote(remote2, sharding_key = rand());
CREATE TABLE t_executable (x UInt8) ENGINE = Executable('no_such_script.py', TabSeparated, (SELECT now()));
CREATE TABLE t_mysql (x UInt8) ENGINE = MySQL('127.0.0.1:1', 'db', (SELECT x FROM t WHERE d < now()), 'user', 'password');
CREATE TABLE t_in_literal (x UInt8) ENGINE = URL(concat('http://127.0.0.1:1/', toString(1 IN (1, 2))), CSV);

-- Allowed: a name that is also a niladic function or a table, as a whole argument, a key, a column of a tuple, a lambda
-- argument or an alias, and in the key expressions of the deprecated MergeTree syntax.
CREATE TABLE t_join (user String, x UInt64) ENGINE = Join(ANY, LEFT, user);
CREATE TABLE t_summing (k UInt8, user UInt64, x UInt64) ENGINE = SummingMergeTree((user, x)) ORDER BY k;
CREATE TABLE t_remote_nc_user (x UInt8) ENGINE = Remote(remote2, user = 'default');
CREATE TABLE t_lambda (x UInt8) ENGINE = URL(concat('http://127.0.0.1:1/', toString(arrayMap(today -> today + 1, [1]))), CSV);
CREATE TABLE t_lambda_body (x UInt8) ENGINE = URL(concat('http://127.0.0.1:1/', toString(arrayMap(today -> today, [1]))), CSV);
CREATE TABLE t_in_lambda (x UInt8) ENGINE = URL(concat('http://127.0.0.1:1/', toString(arrayMap(t_set -> 1 IN t_set, [[1, 2]]))), CSV);
CREATE TABLE t_in_lambda_member (x UInt8) ENGINE = GenerateRandom(arrayCount(t -> 1 IN t.items, [CAST(tuple([1]), 'Tuple(items Array(UInt8))')]));
CREATE TABLE t_alias_in_member (x UInt8) ENGINE = GenerateRandom(tupleElement((CAST(tuple([1]), 'Tuple(items Array(UInt8))') AS t_tuple, 1 IN t_tuple.items), 2));
CREATE TABLE t_alias (x UInt8) ENGINE = URL(concat('http://127.0.0.1:1/', toString((toDate('2000-01-01') AS today) = today)), CSV);
CREATE TABLE t_alias_in (x UInt8) ENGINE = URL(concat('http://127.0.0.1:1/', toString(([1, 2] AS t_set, 1 IN t_set))), CSV);
CREATE TABLE t_alias_in_root (x UInt8) ENGINE = GenerateRandom(length([1] AS t_set) IN t_set);
CREATE TABLE t_alias_in_chain (x UInt8) ENGINE = URL(concat('http://127.0.0.1:1/', toString(([1, 2] AS a, a AS t_set, 1 IN t_set))), CSV);
CREATE TABLE t_alias_in_lambda (x UInt8) ENGINE = GenerateRandom(arrayCount(x -> length(x AS t_set) IN t_set, [[1]]));
CREATE TABLE t_alias_chain (x UInt8) ENGINE = URL(concat('http://127.0.0.1:1/', toString(((1 AS a), (a + 1 AS today), today))), CSV);
CREATE TABLE t_alias_lambda_argument (x UInt8) ENGINE = URL(concat('http://127.0.0.1:1/', toString(((arrayMap(today -> today, [1]) AS a), (a AS today), today))), CSV);
CREATE TABLE t_alias_lambda (x UInt8) ENGINE = URL(concat('http://127.0.0.1:1/', toString(arrayMap(x -> ((toDate('2000-01-01') AS today) = today), [1]))), CSV);
CREATE TABLE t_alias_outer (x UInt8) ENGINE = URL(concat('http://127.0.0.1:1/', toString(((toDate('2000-01-01') AS today), arrayMap(x -> today, [1])))), CSV);
CREATE TABLE t_composition_alias (x UInt8) ENGINE = URL(concat('http://127.0.0.1:1/', toString((arrayMap((x -> 'a') AS getSetting, [1]), arrayMap((x -> 'max_threads') | getSetting, [1])))), CSV);
CREATE TABLE t_composition_deterministic (x UInt8) ENGINE = URL(concat('http://127.0.0.1:1/', arrayElement(arrayMap((x -> x + 1) | toString, [1]), 1)), CSV);
CREATE TABLE t_tf_view AS view(SELECT now() AS x);
CREATE TABLE t_tf_remote (x UInt8) AS remote('127.0.0.{1,2}', currentDatabase(), t_set, rand());
CREATE TABLE t_tf_remote_view (x UInt8) AS remote('127.0.0.1', view(SELECT toUInt8(rand()) AS x));
CREATE TABLE t_tf_executable_input AS executable('06134_no_such_script.sh', 'TabSeparated', 'x UInt8', (SELECT now()));
SET allow_deprecated_syntax_for_merge_tree = 1;
CREATE TABLE t_deprecated_syntax (d Date, user UInt64) ENGINE = MergeTree(d, intHash32(user), (d, intHash32(user)), 8192);
SET allow_deprecated_syntax_for_merge_tree = 0;

-- `compatibility` with an earlier version and the setting allow it, as before. `compatibility` does not change a setting that was set.
SET compatibility = '26.11';
CREATE TABLE t_compatibility (x UInt8) ENGINE = URL(concat('http://127.0.0.1:1/', toString(getSetting('max_threads'))), CSV);
SET compatibility = '';
SET allow_nondeterministic_engine_arguments = 1;
CREATE TABLE t_kv_allowed (p UInt8, x UInt8) ENGINE = S3('http://127.0.0.1:1/test/{_partition_id}.json', 'NOSIGN', 'JSONEachRow', partition_strategy = if(getSetting('use_hive_partitioning'), 'wildcard', 'none')) PARTITION BY p;
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = S3(concat('http://127.0.0.1:1/', toString(getSetting('max_threads'))));
CREATE TABLE t_tf_allowed AS url(concat('http://127.0.0.1:1/', toString(getSetting('max_threads'))), CSV, 'x UInt8');
SET allow_nondeterministic_engine_arguments = 0;

-- A table copied from it inherits the table function and is a new definition.
CREATE TABLE t_tf_copy AS t_tf_allowed; -- { serverError BAD_ARGUMENTS }

-- A stored definition keeps loading.
DETACH TABLE t_kv_allowed;
ATTACH TABLE t_kv_allowed;
SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = 't_kv_allowed';
DETACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
ATTACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
SELECT count() FROM system.databases WHERE name = {CLICKHOUSE_DATABASE_1:String};
DETACH TABLE t_tf_allowed;
ATTACH TABLE t_tf_allowed;
SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = 't_tf_allowed';

-- A backup is user input: RESTORE checks it like CREATE.
BACKUP TABLE t_kv_allowed TO Memory('b') FORMAT Null;
DROP TABLE t_kv_allowed;
RESTORE TABLE t_kv_allowed FROM Memory('b') FORMAT Null; -- { serverError BAD_ARGUMENTS }
RESTORE TABLE t_kv_allowed FROM Memory('b') SETTINGS allow_nondeterministic_engine_arguments = 1 FORMAT Null;
SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = 't_kv_allowed';

-- A full definition in ATTACH is user input too.
ATTACH TABLE t_attach_full UUID '06134000-0000-4000-8000-000000000001' (x UInt8) ENGINE = URL(concat('http://127.0.0.1:1/', toString(getSetting('max_threads'))), CSV); -- { serverError BAD_ARGUMENTS }
ATTACH DATABASE {CLICKHOUSE_DATABASE_2:Identifier} ENGINE = S3(concat('http://127.0.0.1:1/', toString(today()))); -- { serverError BAD_ARGUMENTS }

DROP TABLE t_merge, t_distributed, t_remote, t_remote_quoted, t_remote_nc_key, t_executable, t_mysql, t_in_literal,
    t_join, t_summing, t_remote_nc_user, t_lambda, t_lambda_body, t_in_lambda, t_in_lambda_member, t_alias_in_member,
    t_alias, t_alias_in, t_alias_in_root, t_alias_in_chain, t_alias_in_lambda, t_alias_chain, t_alias_lambda_argument,
    t_alias_lambda, t_alias_outer, t_composition_alias, t_composition_deterministic, t_tf_view, t_tf_remote,
    t_tf_remote_view, t_tf_executable_input, t_deprecated_syntax, t_compatibility, t_kv_allowed, t_tf_allowed, t_local, t_set;
DROP DICTIONARY d_06134;
DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};
DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_2:Identifier};
