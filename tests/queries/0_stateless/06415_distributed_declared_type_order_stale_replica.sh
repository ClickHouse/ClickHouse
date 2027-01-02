#!/usr/bin/env bash
# Tags: shard, replica, no-shared-merge-tree, no-replicated-database
# Tag no-shared-merge-tree: the test needs a stale local `ReplicatedMergeTree` replica.
# Tag no-replicated-database: the two replicas have explicit names on the same server.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
set -e

table="stale_${CLICKHOUSE_DATABASE}"

function cleanup()
{
    $CLICKHOUSE_CLIENT --query "DROP TABLE IF EXISTS dist; DROP TABLE IF EXISTS default.$table;
        DROP TABLE IF EXISTS $table SYNC; DROP TABLE IF EXISTS source SYNC;"
}
trap cleanup EXIT
cleanup

# An empty database in `Distributed` and a stale replica both produce expected warnings.
$CLICKHOUSE_CLIENT --send_logs_level=error --query "
    CREATE TABLE $table (a Int8, b String) ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX', 'local') ORDER BY a;
    CREATE TABLE source AS $table ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX', 'source') ORDER BY a;
    CREATE TABLE default.$table (a String, b Int8) ENGINE = MergeTree ORDER BY b;
    CREATE TABLE dist (a Int8, b Int8) ENGINE = Distributed(test_cluster_1_shard_3_replicas_1_unavailable, '', $table);
    INSERT INTO default.$table VALUES ('9', 9), ('20', 20);
    INSERT INTO $table VALUES (10, '10');
    SYSTEM SYNC REPLICA $table;
    SYSTEM STOP REPLICATION QUEUES $table;
    INSERT INTO source VALUES (11, '11');
    SYSTEM SYNC REPLICA $table PULL;
"

# The delay is measured in whole seconds from the oldest queued insert.
start=$EPOCHSECONDS
while clickhouse_test_time_left; do
    delay=$($CLICKHOUSE_CLIENT --query "SELECT absolute_delay FROM system.replicas WHERE database = currentDatabase() AND table = '$table'")
    if ((delay > 0)); then
        break
    fi
    if ((EPOCHSECONDS - start > 30)); then
        echo "Timed out waiting for replica $table to become stale" >&2
        exit 1
    fi
    sleep 0.1
done

$CLICKHOUSE_CLIENT --send_logs_level=error --query "
    SET prefer_localhost_replica = 1, load_balancing = 'in_order', serialize_query_plan = 0,
        automatic_parallel_replicas_mode = 0, enable_parallel_replicas = 0;

    -- Within the delay threshold the local plan reads the current database.
    SELECT a FROM dist ORDER BY a DESC LIMIT 1 SETTINGS max_replica_delay_for_distributed_queries = 3600;

    -- A stale replica sends the query over TCP, where the same table name resolves in \`default\`.
    SET max_replica_delay_for_distributed_queries = 1, fallback_to_stale_replicas_for_distributed_queries = 0;
    SELECT a FROM dist ORDER BY a DESC LIMIT 1; -- { serverError INCOMPATIBLE_COLUMNS }
    SELECT b FROM dist ORDER BY b DESC LIMIT 1;

    -- The delayed read can also use TCP.
    SET fallback_to_stale_replicas_for_distributed_queries = 1;
    SELECT a FROM dist ORDER BY a DESC LIMIT 1; -- { serverError INCOMPATIBLE_COLUMNS }
    SELECT b FROM dist ORDER BY b DESC LIMIT 1;
"
