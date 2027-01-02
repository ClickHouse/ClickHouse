#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs MinIO

# A `DEFAULT` of the destination table of an `INSERT ... SELECT FROM <cluster function>` that reads a column of the
# table must read the column of the files the `SELECT` binds to it. All nodes of the cluster below are this server.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -eu

S3_DIR="http://localhost:11111/test/${CLICKHOUSE_DATABASE}/06506"
CLUSTER="test_cluster_one_shard_three_replicas_localhost"

function write_file()
{
    $CLICKHOUSE_CLIENT -q "INSERT INTO FUNCTION s3('${S3_DIR}/$1', 'JSONEachRow', '$2') SETTINGS s3_truncate_on_insert = 1 VALUES $3"
}

# `SELECT a, x, ...` binds the column `x` of the files to the column `y` of the table, so `DEFAULT x` must not read it,
# while `w DEFAULT z + 10` still reads `z`.
write_file col_1.jsonl "a UInt32, x UInt32" "(1, 2)"
write_file col_2.jsonl "a UInt32, x UInt32, z UInt32" "(3, 4, 6)"
$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS col_06506;
    DROP TABLE IF EXISTS col_dist_06506;
    DROP TABLE IF EXISTS col_input_06506;
    CREATE TABLE col_06506 (x UInt32, y UInt32, z UInt32 DEFAULT x, w UInt32 DEFAULT z + 10) ENGINE = MergeTree ORDER BY x;
    CREATE TABLE col_dist_06506 AS col_06506 ENGINE = Distributed('test_cluster_two_shards_localhost', currentDatabase(), col_06506, x);
    CREATE TABLE col_input_06506 AS col_06506;
"

function check_col()
{
    echo "--- $1 ---"
    $CLICKHOUSE_CLIENT -q "SELECT x, y, z, w FROM $2 ORDER BY x"
    $CLICKHOUSE_CLIENT -q "TRUNCATE TABLE $2"
}

$CLICKHOUSE_CLIENT -q "
    INSERT INTO col_06506 SELECT a, x, z, w FROM s3('${S3_DIR}/col_{1,2}.jsonl', 'JSONEachRow')
    SETTINGS parallel_replicas_for_cluster_engines = 0"
check_col "DEFAULT reading a column bound to another column, s3" col_06506

$CLICKHOUSE_CLIENT -q "
    INSERT INTO col_dist_06506 SELECT a, x, z, w FROM s3Cluster('${CLUSTER}', '${S3_DIR}/col_{1,2}.jsonl', 'JSONEachRow')
    SETTINGS parallel_distributed_insert_select = 2, distributed_foreground_insert = 1"
check_col "DEFAULT reading a column bound to another column, s3Cluster" col_06506

printf '{"a":1,"x":2}\n{"a":3,"x":4,"z":6}\n' | $CLICKHOUSE_CLIENT -q "INSERT INTO col_input_06506 SELECT a, x, z, w FROM input() FORMAT JSONEachRow"
check_col "DEFAULT reading a column bound to another column, input()" col_input_06506

# A column of the files named `toString` is bound to `junk`, and in the files' structure it shadows the function the
# `DEFAULT` calls, so the `INSERT` fails instead of the `DEFAULT` being dropped.
write_file fname.jsonl "id UInt32, toString UInt32" "(1, 7)"
$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS fname_dist_06506;
    DROP TABLE IF EXISTS fname_06506;
    CREATE TABLE fname_06506 (id UInt32, junk UInt32, s Array(String) DEFAULT arrayMap(toString, [id])) ENGINE = MergeTree ORDER BY id;
    CREATE TABLE fname_dist_06506 AS fname_06506 ENGINE = Distributed('test_cluster_two_shards_localhost', currentDatabase(), fname_06506, id);
"
echo "--- column of the files named like a function a DEFAULT calls ---"
$CLICKHOUSE_CLIENT -q "
    INSERT INTO fname_06506 SELECT id, toString, s FROM s3('${S3_DIR}/fname.jsonl', 'JSONEachRow')
    SETTINGS parallel_replicas_for_cluster_engines = 0" 2>&1 | grep -o -m1 ILLEGAL_TYPE_OF_ARGUMENT
$CLICKHOUSE_CLIENT -q "
    INSERT INTO fname_dist_06506 SELECT id, toString, s FROM s3Cluster('${CLUSTER}', '${S3_DIR}/fname.jsonl', 'JSONEachRow')
    SETTINGS parallel_distributed_insert_select = 2, distributed_foreground_insert = 1" 2>&1 | grep -o -m1 ILLEGAL_TYPE_OF_ARGUMENT
$CLICKHOUSE_CLIENT -q "SELECT count() FROM fname_06506"

# `SELECT y, y, z` binds the column `y` of the files to both `x` and `y` of the table, so `DEFAULT y + 1` reads it.
write_file dup.jsonl "y UInt32" "(5)"
$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS dup_dist_06506;
    DROP TABLE IF EXISTS dup_06506;
    DROP TABLE IF EXISTS dup_input_06506;
    CREATE TABLE dup_06506 (x UInt32, y UInt32, z UInt32 DEFAULT y + 1) ENGINE = MergeTree ORDER BY x;
    CREATE TABLE dup_input_06506 AS dup_06506;
    CREATE TABLE dup_dist_06506 AS dup_06506 ENGINE = Distributed('test_cluster_two_shards_localhost', currentDatabase(), dup_06506, x);
"

function check_dup()
{
    echo "--- $1 ---"
    $CLICKHOUSE_CLIENT -q "SELECT * FROM $2"
    $CLICKHOUSE_CLIENT -q "TRUNCATE TABLE $2"
}

$CLICKHOUSE_CLIENT -q "
    INSERT INTO dup_06506 SELECT y, y, z FROM s3('${S3_DIR}/dup.jsonl', 'JSONEachRow')
    SETTINGS parallel_replicas_for_cluster_engines = 0"
check_dup "column selected twice, s3" dup_06506

$CLICKHOUSE_CLIENT -q "
    INSERT INTO dup_06506 SELECT y, y, z FROM s3Cluster('${CLUSTER}', '${S3_DIR}/dup.jsonl', 'JSONEachRow')
    SETTINGS parallel_distributed_insert_select = 0"
check_dup "column selected twice, s3Cluster" dup_06506

$CLICKHOUSE_CLIENT -q "
    INSERT INTO dup_dist_06506 SELECT y, y, z FROM s3Cluster('${CLUSTER}', '${S3_DIR}/dup.jsonl', 'JSONEachRow')
    SETTINGS parallel_distributed_insert_select = 2, distributed_foreground_insert = 1"
check_dup "column selected twice, s3Cluster into Distributed with a deterministic sharding key" dup_06506

echo '{"y":5}' | $CLICKHOUSE_CLIENT -q "INSERT INTO dup_input_06506 SELECT y, y, z FROM input() FORMAT JSONEachRow"
check_dup "column selected twice, input()" dup_input_06506

$CLICKHOUSE_CLIENT -q "
    DROP TABLE col_dist_06506;
    DROP TABLE col_06506;
    DROP TABLE col_input_06506;
    DROP TABLE fname_dist_06506;
    DROP TABLE fname_06506;
    DROP TABLE dup_dist_06506;
    DROP TABLE dup_06506;
    DROP TABLE dup_input_06506;
"
