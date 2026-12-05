#!/usr/bin/env bash

# Files already queued by an async `Distributed` insert for a shard that `ALTER CLUSTER` removed from the cluster
# keep the connection pool they were queued with. The queue refreshes its pool before each send, but a shard that is
# no longer in the cluster has no new endpoint, so `SYSTEM FLUSH DISTRIBUTED` still sends its files to the old one,
# as it does for a dropped cluster, instead of failing with a pool that has no nested pools.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

cluster="test_sql_cluster_${CLICKHOUSE_DATABASE}"
data="data_06037"
dist="dist_06037"

cleanup()
{
    $CLICKHOUSE_CLIENT --query "DROP TABLE IF EXISTS ${dist}" >/dev/null 2>&1 || :
    $CLICKHOUSE_CLIENT --query "DROP TABLE IF EXISTS ${data}" >/dev/null 2>&1 || :
    $CLICKHOUSE_CLIENT --query "DROP CLUSTER IF EXISTS ${cluster}" >/dev/null 2>&1 || :
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT --query "DROP CLUSTER IF EXISTS ${cluster}"

$CLICKHOUSE_CLIENT --query "
CREATE CLUSTER ${cluster} (
    SHARD (host = '127.0.0.1', port = ${CLICKHOUSE_PORT_TCP}),
    SHARD (host = '127.0.0.2', port = ${CLICKHOUSE_PORT_TCP})
)
"

$CLICKHOUSE_CLIENT --query "CREATE TABLE ${data} (x UInt64) ENGINE = MergeTree ORDER BY x"
$CLICKHOUSE_CLIENT --query "CREATE TABLE ${dist} AS ${data} ENGINE = Distributed(${cluster}, currentDatabase(), ${data}, x)"

# Queue one file per shard, but do not send them yet.
$CLICKHOUSE_CLIENT --query "SYSTEM STOP DISTRIBUTED SENDS ${dist}"
$CLICKHOUSE_CLIENT --distributed_foreground_insert 0 --prefer_localhost_replica 0 \
    --query "INSERT INTO ${dist} (x) VALUES (0), (1)"
$CLICKHOUSE_CLIENT --query "SELECT 'queued', count(), sum(data_files) FROM system.distribution_queue WHERE database = currentDatabase() AND table = '${dist}'"

# Remove the second shard.
$CLICKHOUSE_CLIENT --query "
ALTER CLUSTER ${cluster} (
    SHARD (host = '127.0.0.1', port = ${CLICKHOUSE_PORT_TCP})
)
"

# The sender logs that the shard is no longer in the cluster, which is expected here.
$CLICKHOUSE_CLIENT --send_logs_level fatal --query "SYSTEM START DISTRIBUTED SENDS ${dist}"
$CLICKHOUSE_CLIENT --send_logs_level fatal --query "SYSTEM FLUSH DISTRIBUTED ${dist}"
$CLICKHOUSE_CLIENT --query "SELECT 'pending', sum(data_files) FROM system.distribution_queue WHERE database = currentDatabase() AND table = '${dist}'"
$CLICKHOUSE_CLIENT --query "SELECT 'rows', groupArray(x) FROM (SELECT x FROM ${data} ORDER BY x)"
