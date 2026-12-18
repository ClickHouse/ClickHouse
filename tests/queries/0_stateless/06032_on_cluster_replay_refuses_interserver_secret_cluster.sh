#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The hosts of `ON CLUSTER` run without the user. Over a cluster with an interserver secret such a query would run with
# full access on the next server, so the hosts refuse to send it, also for a user who may read the collection, and also
# rows that a `Distributed` table would send later.

db="${CLICKHOUSE_DATABASE}_atomic"
nc="nc_${CLICKHOUSE_TEST_UNIQUE_NAME}"
user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -m -q "DROP DATABASE IF EXISTS $db SYNC; DROP NAMED COLLECTION IF EXISTS $nc; DROP USER IF EXISTS $user;"
}
trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} -m -q "
    CREATE DATABASE $db ENGINE = Atomic;
    CREATE NAMED COLLECTION $nc AS json_str = '{\"credential\":\"secret\"}', probability = 0;
    CREATE VIEW $db.invoker SQL SECURITY INVOKER AS SELECT * FROM fuzzJSON($nc);
    CREATE TABLE $db.target (x UInt64) ENGINE = Memory;
    CREATE USER $user;
    GRANT CREATE TABLE, INSERT, SELECT ON $db.* TO $user;
    GRANT TABLE ENGINE ON Memory TO $user;
    GRANT CLUSTER, REMOTE ON *.* TO $user;
    GRANT SELECT ON system.named_collections TO $user;"

# Prints the refusal or the rows that the table got.
create_table()
{
    local label=$1 client_args=$2 select=$3
    local output
    # shellcheck disable=SC2086
    output=$(${CLICKHOUSE_CLIENT} $client_args -q "
        CREATE TABLE $db.t ON CLUSTER test_shard_localhost ENGINE = Memory
        AS SELECT * FROM cluster(test_cluster_interserver_secret, $select) LIMIT 1
        SETTINGS prefer_localhost_replica = 0 FORMAT Null" 2>&1 | grep -o -m1 "cannot be sent over the interserver secret" | head -1)
    echo "$label: ${output:-$(${CLICKHOUSE_CLIENT} -q "SELECT * FROM $db.t")}"
    ${CLICKHOUSE_CLIENT} -q "DROP TABLE IF EXISTS $db.t SYNC"
}

echo "without NAMED COLLECTION"
echo "local: $(${CLICKHOUSE_CLIENT} --user "$user" -q "
    SELECT * FROM cluster(test_cluster_interserver_secret, $db.invoker) LIMIT 1
    SETTINGS prefer_localhost_replica = 0" 2>&1 | grep -o -m1 "the grant NAMED COLLECTION" | head -1)"
create_table "invoker view" "--user $user" "$db.invoker"
create_table "system.named_collections" "--user $user" "system.named_collections"

echo "with NAMED COLLECTION"
create_table "invoker view" "" "$db.invoker"

# A `Distributed` table queues the rows that it sends later, without the replay.
echo "queued insert: $(${CLICKHOUSE_CLIENT} -q "
    CREATE TABLE $db.queued ON CLUSTER test_shard_localhost ENGINE = Distributed(test_cluster_interserver_secret, $db, target, x)
    AS SELECT toUInt64(1) AS x
    SETTINGS prefer_localhost_replica = 0, distributed_foreground_insert = 0 FORMAT Null" 2>&1 \
    | grep -o -m1 "cannot be sent over the interserver secret" | head -1)"
${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH DISTRIBUTED $db.queued" 2>/dev/null
echo "rows sent: $(${CLICKHOUSE_CLIENT} -q "SELECT count() FROM $db.target")"
