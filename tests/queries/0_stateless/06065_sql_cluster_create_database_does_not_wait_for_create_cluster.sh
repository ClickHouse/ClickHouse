#!/usr/bin/env bash
# Tags: zookeeper, no-parallel, no-fasttest
# no-parallel: pauses `CREATE CLUSTER` with a server-global failpoint.
# no-fasttest: enables a server-global failpoint.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `CREATE CLUSTER db` takes the mutex of the SQL cluster factory and then the DDL guard of the database `db`.
# `CREATE DATABASE db ENGINE = Replicated` holds that guard while it checks that no SQL cluster owns the name.
# If that check waited for the mutex of the factory, the two queries could wait for each other forever.
#
# Here `CREATE CLUSTER` is paused while it holds the mutex of the factory, right before it takes the guard.
# `CREATE DATABASE` must finish nevertheless. Then `CREATE CLUSTER` continues and finds the database.

db="d06065_${CLICKHOUSE_DATABASE}"
zk_path="/test/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/${db}"
create_cluster_log="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.cluster.log"
failpoint="sql_cluster_create_pause_before_database_guard"

cleanup()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${failpoint}" >/dev/null 2>&1 || :
    $CLICKHOUSE_CLIENT -q "DROP DATABASE IF EXISTS ${db} SYNC" >/dev/null 2>&1 || :
    $CLICKHOUSE_CLIENT -q "DROP CLUSTER IF EXISTS ${db}" >/dev/null 2>&1 || :
    rm -f "$create_cluster_log"
}
trap cleanup EXIT
cleanup

$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT ${failpoint}"

$CLICKHOUSE_CLIENT -q "CREATE CLUSTER ${db} (SHARD (host = '127.0.0.1', port = ${CLICKHOUSE_PORT_TCP}))" >"$create_cluster_log" 2>&1 &
create_cluster_pid=$!

$CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT ${failpoint} PAUSE"

if output="$($CLICKHOUSE_CLIENT -q "CREATE DATABASE ${db} ENGINE = Replicated('${zk_path}', 's1', 'r1')" 2>&1)"
then
    echo "create database: OK"
else
    echo "create database: ${output}"
fi

$CLICKHOUSE_CLIENT -q "SYSTEM NOTIFY FAILPOINT ${failpoint}"
wait "$create_cluster_pid"
if grep -q "CLUSTER_ALREADY_EXISTS" "$create_cluster_log"
then
    echo "create cluster: CLUSTER_ALREADY_EXISTS"
else
    echo "create cluster: unexpected"
    cat "$create_cluster_log"
fi

$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.databases WHERE name = '${db}'"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.clusters WHERE cluster = '${db}' AND source = 'SQL'"
