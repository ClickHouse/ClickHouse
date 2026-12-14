#!/usr/bin/env bash
# Tags: zookeeper

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The stress test runs a fuzzer on the server. It runs changed copies of each query.
# A copy of `DETACH DATABASE` can detach a database again. Then the cleanup does not drop it,
# and the server cannot load it after a restart, because its named collection is gone.
CLICKHOUSE_CLIENT="$CLICKHOUSE_CLIENT --ast_fuzzer_runs 0"

secret_collection="secret_collection_${CLICKHOUSE_DATABASE}"
plain_collection="plain_collection_${CLICKHOUSE_DATABASE}"
db="${CLICKHOUSE_DATABASE}_replicated"
tables_db="${CLICKHOUSE_DATABASE}_tables"
zk_path="/test/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/db"

function reattach_database()
{
    $CLICKHOUSE_CLIENT -q "DETACH DATABASE $1"
    # The server can log a warning about the ignored secret. Do not send it to the client.
    $CLICKHOUSE_CLIENT -q "SET send_logs_level = 'error'; ATTACH DATABASE $1"
}

# Prints the error of a query that must fail. `prefer_localhost_replica = 0` makes a query connect to a replica.
function error_of()
{
    $CLICKHOUSE_CLIENT --prefer_localhost_replica 0 -q "$1" 2>&1 | grep -o -m1 "BAD_ARGUMENTS"
}

function files_in_queue()
{
    $CLICKHOUSE_CLIENT -q "SELECT data_files FROM system.distribution_queue WHERE database = '${tables_db}' AND table = 'dist'"
}

$CLICKHOUSE_CLIENT -q "CREATE NAMED COLLECTION ${secret_collection} AS cluster_secret = 'secret'"
$CLICKHOUSE_CLIENT -q "CREATE NAMED COLLECTION ${plain_collection} AS cluster_username = 'default'"

echo "--- A named collection created with SQL must not set the cluster secret"
echo "CREATE DATABASE: $(error_of "CREATE DATABASE ${db} ENGINE = Replicated('${zk_path}', 's1', 'r1') SETTINGS collection_name = '${secret_collection}'")"
echo "databases: $($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.databases WHERE name = '${db}'")"

# A named collection created with SQL is accepted when it has no cluster secret.
$CLICKHOUSE_CLIENT -q "CREATE DATABASE ${db} ENGINE = Replicated('${zk_path}', 's1', 'r1') SETTINGS collection_name = '${plain_collection}'"

# These tables use the cluster of the database.
$CLICKHOUSE_CLIENT -q "CREATE DATABASE ${tables_db}"
$CLICKHOUSE_CLIENT -q "CREATE TABLE ${tables_db}.local (x UInt8) ENGINE = MergeTree ORDER BY x"
$CLICKHOUSE_CLIENT -q "CREATE TABLE ${tables_db}.dist (x UInt8) ENGINE = Distributed('${db}', '${tables_db}', 'local') SETTINGS flush_on_detach = 0"
$CLICKHOUSE_CLIENT -q "CREATE TABLE ${tables_db}.t_cluster AS cluster('${db}', system.one)"
$CLICKHOUSE_CLIENT -q "CREATE TABLE ${tables_db}.t_all_replicas AS clusterAllReplicas('${db}', system.one)"
$CLICKHOUSE_CLIENT -q "CREATE TABLE ${tables_db}.t_remote ENGINE = Remote(${db}, system, one)"

echo "--- An async insert leaves a file that is not sent yet"
$CLICKHOUSE_CLIENT -q "SYSTEM STOP DISTRIBUTED SENDS ${tables_db}.dist"
$CLICKHOUSE_CLIENT --prefer_localhost_replica 0 --distributed_foreground_insert 0 -q "INSERT INTO ${tables_db}.dist VALUES (1)"
echo "files in the queue: $(files_in_queue)"

echo "--- The named collection gets the cluster secret later: the databases still load, connections fail"
$CLICKHOUSE_CLIENT -q "ALTER NAMED COLLECTION ${plain_collection} SET cluster_secret = 'secret'"
reattach_database "${db}"
reattach_database "${tables_db}"
echo "tables: $($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.tables WHERE database = '${tables_db}'")"
echo "cluster function: $(error_of "SELECT * FROM cluster('${db}', system.one)")"
for table in dist t_cluster t_all_replicas t_remote
do
    echo "${table}: $(error_of "SELECT * FROM ${tables_db}.${table}")"
done

# The flush fails, because the file cannot be sent. The file stays in the queue.
echo "flush: $(error_of "SYSTEM FLUSH DISTRIBUTED ${tables_db}.dist")"
echo "files in the queue: $(files_in_queue)"

echo "--- The named collection loses the cluster secret: the flush sends the file"
$CLICKHOUSE_CLIENT -q "ALTER NAMED COLLECTION ${plain_collection} DELETE cluster_secret"
reattach_database "${db}"
reattach_database "${tables_db}"
$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH DISTRIBUTED ${tables_db}.dist"
echo "rows: $($CLICKHOUSE_CLIENT -q "SELECT count() FROM ${tables_db}.local")"

$CLICKHOUSE_CLIENT -q "DROP DATABASE ${tables_db} SYNC"
$CLICKHOUSE_CLIENT -q "DROP DATABASE ${db} SYNC"
$CLICKHOUSE_CLIENT -q "DROP NAMED COLLECTION ${secret_collection}"
$CLICKHOUSE_CLIENT -q "DROP NAMED COLLECTION ${plain_collection}"
