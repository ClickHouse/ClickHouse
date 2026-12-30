#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An alias in the body of a lambda with the name of a parameter: the parameter shadows it inside the lambda.
$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS t_lambda_alias;
    CREATE TABLE t_lambda_alias (a Array(UInt64)) ENGINE = Memory;
"
$CLICKHOUSE_CLIENT -q "INSERT INTO t_lambda_alias VALUES (arrayMap(x -> (toUInt64(7) AS x) + x, [1]))"
$CLICKHOUSE_CLIENT -q "INSERT INTO t_lambda_alias VALUES (arrayMap(x -> arrayMap(y -> (toUInt64(7) AS x) + x + y, [1])[1], [1]))"
$CLICKHOUSE_CLIENT -q "
    SELECT a FROM t_lambda_alias ORDER BY a;
    DROP TABLE t_lambda_alias;
"

# The same in a sharding key.
$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS d_lambda_alias;
    CREATE TABLE d_lambda_alias (a UInt64) ENGINE = Remote('127.0.0.{1,2}:19999', 'default', 'unused', 'default', '', arraySum(arrayMap(x -> (x AS x), [a])));
    SELECT 'created';
    DROP TABLE d_lambda_alias;
"

# With `prefer_column_name_to_alias`, a column is not replaced with an alias of a lambda body or with a compound alias of the same name.
# The runtime sharding key is built with the global context, so the setting is set for the whole process.
for prefer in 0 1
do
    echo "prefer_column_name_to_alias = $prefer"
    data_path="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME}_$prefer"
    rm -rf "$data_path"
    $CLICKHOUSE_LOCAL --prefer_column_name_to_alias=$prefer --path="$data_path" -q "
        CREATE TABLE d (a UInt64, c UInt64) ENGINE = Remote('127.0.0.{1,2}:19999', 'default', 'unused', 'default', '', arraySum(arrayMap(x -> (a AS c), [1])) + c);
        CREATE TABLE d2 (a UInt64, \`c.x\` UInt64) ENGINE = Remote('127.0.0.{1,2}:19999', 'default', 'unused', 'default', '', (a AS \`c.x\`) + c.x);
        SYSTEM STOP DISTRIBUTED SENDS d;
        SYSTEM STOP DISTRIBUTED SENDS d2;
        INSERT INTO d SETTINGS distributed_foreground_insert = 0 VALUES (1, 0);
        INSERT INTO d2 SETTINGS distributed_foreground_insert = 0 VALUES (1, 0);
        SELECT table, extract(data_path, 'shard[0-9]+_replica[0-9]+'), data_files FROM system.distribution_queue ORDER BY table;
    "
    rm -rf "$data_path"
done
