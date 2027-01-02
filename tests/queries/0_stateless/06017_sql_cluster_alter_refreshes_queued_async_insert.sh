#!/usr/bin/env bash

# Files already queued by an async `Distributed` insert are sent with the topology after `ALTER CLUSTER`,
# even if no other insert comes after it. The queue refreshes its connection pool before each send,
# so `SYSTEM FLUSH DISTRIBUTED` (and the background sender) do not keep the pool of the previous endpoint.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

cluster="test_sql_cluster_${CLICKHOUSE_DATABASE}"
data="data_06017"
dist="dist_06017"
user_a="host_a_${CLICKHOUSE_DATABASE}"
user_b="host_b_${CLICKHOUSE_DATABASE}"

cleanup()
{
    $CLICKHOUSE_CLIENT --query "DROP TABLE IF EXISTS ${dist}" >/dev/null 2>&1 || :
    $CLICKHOUSE_CLIENT --query "DROP TABLE IF EXISTS ${data}" >/dev/null 2>&1 || :
    $CLICKHOUSE_CLIENT --query "DROP CLUSTER IF EXISTS ${cluster}" >/dev/null 2>&1 || :
    $CLICKHOUSE_CLIENT --query "DROP USER IF EXISTS ${user_a}, ${user_b}" >/dev/null 2>&1 || :
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT --query "DROP CLUSTER IF EXISTS ${cluster}"
$CLICKHOUSE_CLIENT --query "DROP USER IF EXISTS ${user_a}, ${user_b}"

$CLICKHOUSE_CLIENT --query "CREATE USER ${user_a} IDENTIFIED WITH no_password"
$CLICKHOUSE_CLIENT --query "CREATE USER ${user_b} IDENTIFIED WITH no_password"

$CLICKHOUSE_CLIENT --query "
CREATE CLUSTER ${cluster} (
    SHARD (host = '127.0.0.1', port = ${CLICKHOUSE_PORT_TCP}, user = '${user_a}')
)
"

$CLICKHOUSE_CLIENT --query "CREATE TABLE ${data} (x UInt64) ENGINE = MergeTree ORDER BY x"
$CLICKHOUSE_CLIENT --query "CREATE TABLE ${dist} AS ${data} ENGINE = Distributed(${cluster}, currentDatabase(), ${data})"
$CLICKHOUSE_CLIENT --query "GRANT INSERT ON ${CLICKHOUSE_DATABASE}.${data} TO ${user_a}, ${user_b}"

# Queue the file and build the queue with the pool of the first endpoint, but do not send it yet.
$CLICKHOUSE_CLIENT --query "SYSTEM STOP DISTRIBUTED SENDS ${dist}"
$CLICKHOUSE_CLIENT --distributed_foreground_insert 0 --prefer_localhost_replica 0 --log_comment '06017_queued' \
    --query "INSERT INTO ${dist} (x) SELECT 1"
$CLICKHOUSE_CLIENT --query "SELECT 'queued', sum(data_files) FROM system.distribution_queue WHERE database = currentDatabase() AND table = '${dist}'"

$CLICKHOUSE_CLIENT --query "
ALTER CLUSTER ${cluster} (
    SHARD (host = '127.0.0.2', port = ${CLICKHOUSE_PORT_TCP}, user = '${user_b}')
)
"

# No insert after `ALTER CLUSTER`: only the flush sends the queued file.
$CLICKHOUSE_CLIENT --query "SYSTEM START DISTRIBUTED SENDS ${dist}"
$CLICKHOUSE_CLIENT --query "SYSTEM FLUSH DISTRIBUTED ${dist}"
$CLICKHOUSE_CLIENT --query "SELECT 'rows', count() FROM ${data}"

$CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS query_log"
$CLICKHOUSE_CLIENT --query "
SELECT if(user = '${user_b}', 'new_host', if(user = '${user_a}', 'old_host', user))
FROM system.query_log
WHERE event_date >= yesterday()
  AND type = 'QueryFinish'
  AND has(databases, currentDatabase())
  AND log_comment = '06017_queued'
  AND user IN ('${user_a}', '${user_b}')
ORDER BY event_time_microseconds
LIMIT 1
"
