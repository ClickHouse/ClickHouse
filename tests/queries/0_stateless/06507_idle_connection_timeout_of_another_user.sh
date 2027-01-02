#!/usr/bin/env bash
# Tags: zookeeper
# Servers keep connections to each other in a pool, and queries of different users share them.
# `idle_connection_timeout` of one user must not close a connection that a query of another user can take.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="u_${CLICKHOUSE_DATABASE}"
# A `Replicated` database has its own cluster, so other tests do not use its connections.
db_secret="${CLICKHOUSE_DATABASE}_secret"
db_no_secret="${CLICKHOUSE_DATABASE}_no_secret"
zk_path="/test/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}"

$CLICKHOUSE_CLIENT -q "
    CREATE DATABASE ${db_secret} ENGINE = Replicated('${zk_path}/secret', 's1', 'r1') SETTINGS collection_name = 'replicated_database_cluster_secret';
    CREATE DATABASE ${db_no_secret} ENGINE = Replicated('${zk_path}/no_secret', 's1', 'r1');
    CREATE USER ${user} SETTINGS idle_connection_timeout = 1;
    GRANT CREATE TEMPORARY TABLE, REMOTE ON *.* TO ${user};
    GRANT SELECT ON system.one TO ${user};
"

for db in "$db_secret" "$db_no_secret"; do
    $CLICKHOUSE_CLIENT --user "$user" --prefer_localhost_replica 0 -q "SELECT * FROM cluster('${db}', system.one) FORMAT Null"
done
# Longer than `idle_connection_timeout` of the user.
sleep 3
for db in "$db_secret" "$db_no_secret"; do
    $CLICKHOUSE_CLIENT --query_id "${db}_query" --prefer_localhost_replica 0 -q "SELECT * FROM cluster('${db}', system.one) FORMAT Null"
done

$CLICKHOUSE_CLIENT -q "
    SYSTEM FLUSH LOGS query_log;
    SELECT
        if(query_id = '${db_secret}_query', 'secret', 'no secret'),
        ProfileEvents['DistributedConnectionTries'] > 0 AS used_the_pool,
        ProfileEvents['DistributedConnectionConnectCount'] AS new_connections
    FROM system.query_log
    WHERE event_date >= yesterday() AND current_database = currentDatabase()
        AND query_id IN ('${db_secret}_query', '${db_no_secret}_query') AND type = 'QueryFinish'
    ORDER BY query_id DESC;
"

$CLICKHOUSE_CLIENT -q "
    DROP DATABASE ${db_secret} SYNC;
    DROP DATABASE ${db_no_secret} SYNC;
    DROP USER ${user};
"
