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
user="user_${CLICKHOUSE_DATABASE}"
zk_path="/test/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/db"

function reattach_database()
{
    $CLICKHOUSE_CLIENT -q "DETACH DATABASE $1"
    # The server can log a warning about the ignored secret. Do not send it to the client.
    $CLICKHOUSE_CLIENT -q "SET send_logs_level = 'error'; ATTACH DATABASE $1"
}

# Prints whether a query of the restricted user runs on a replica as this user.
# `prefer_localhost_replica = 0` makes the query connect to a replica.
# `currentUser` always returns the initial user, so read the user of the remote query from `system.processes`.
function runs_as_initial_user()
{
    $CLICKHOUSE_CLIENT --user "${user}" --prefer_localhost_replica 0 -q "
        SELECT user = '${user}' FROM cluster('${db}', system.processes)
        WHERE initial_query_id = initialQueryID() AND NOT is_initial_query"
}

$CLICKHOUSE_CLIENT -q "CREATE NAMED COLLECTION ${secret_collection} AS cluster_secret = 'secret'"
$CLICKHOUSE_CLIENT -q "CREATE NAMED COLLECTION ${plain_collection} AS cluster_username = 'default'"
$CLICKHOUSE_CLIENT -q "CREATE USER ${user}"
$CLICKHOUSE_CLIENT -q "GRANT CREATE TEMPORARY TABLE, REMOTE ON *.* TO ${user}"
$CLICKHOUSE_CLIENT -q "GRANT SELECT ON system.processes TO ${user}"

echo "--- A named collection created with SQL must not set the cluster secret"
echo "CREATE DATABASE: $($CLICKHOUSE_CLIENT -q "CREATE DATABASE ${db} ENGINE = Replicated('${zk_path}', 's1', 'r1') SETTINGS collection_name = '${secret_collection}'" 2>&1 | grep -o -m1 "BAD_ARGUMENTS")"
echo "databases: $($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.databases WHERE name = '${db}'")"

echo "--- Without a cluster secret a remote query runs as the cluster user"
$CLICKHOUSE_CLIENT -q "CREATE DATABASE ${db} ENGINE = Replicated('${zk_path}', 's1', 'r1') SETTINGS collection_name = '${plain_collection}'"
echo "runs as the initial user: $(runs_as_initial_user)"

echo "--- The named collection gets the cluster secret later: the database still loads"
$CLICKHOUSE_CLIENT -q "ALTER NAMED COLLECTION ${plain_collection} SET cluster_secret = 'secret'"
reattach_database "${db}"
echo "databases: $($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.databases WHERE name = '${db}'")"

# The database replaces the secret with a random one. The cluster stays in interserver mode,
# so a remote query does not run as the cluster user. This server knows its own random secret.
echo "runs as the initial user: $(runs_as_initial_user)"

# A database that a failed statement leaves behind needs its named collection at the next server start.
$CLICKHOUSE_CLIENT -q "DROP DATABASE ${db} SYNC" && $CLICKHOUSE_CLIENT -q "DROP NAMED COLLECTION ${plain_collection}"
$CLICKHOUSE_CLIENT -q "DROP USER ${user}"
$CLICKHOUSE_CLIENT -q "DROP NAMED COLLECTION ${secret_collection}"
