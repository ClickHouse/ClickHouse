#!/usr/bin/env bash
# Tags: replica, no-shared-merge-tree, no-replicated-database, no-async-insert
# Tag no-shared-merge-tree: SharedMergeTree has no insert quorum.
# Tag no-replicated-database: two explicit replicas share one ZooKeeper path.
# Tag no-async-insert: a sequential quorum insert cannot be asynchronous.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

QUORUM_SETTINGS="SETTINGS insert_quorum = 2, insert_quorum_parallel = 0, insert_keeper_fault_injection_probability = 0"
KEEPER_PATH="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"

# Waits until the query returns 1, at most 60 seconds.
wait_for()
{
    local deadline=$((SECONDS + 60))
    while [ $SECONDS -lt $deadline ]; do
        [ "$($CLICKHOUSE_CLIENT -q "$1")" = 1 ] && break
        sleep 0.1
    done
}

sequential_count()
{
    $CLICKHOUSE_CLIENT -q "SELECT count() FROM $1 WHERE part_key = $2 SETTINGS select_sequential_consistency = 1" 2>&1 | grep -oE -m1 '^[0-9]+$|\([A-Z_]{5,}\)'
}

last_part_contains()
{
    echo "SELECT count() FROM system.zookeeper WHERE path = '$KEEPER_PATH/quorum' AND name = 'last_part' AND value LIKE '%$1%'"
}

$CLICKHOUSE_CLIENT -q "CREATE TABLE t_r1 (part_key Int64, id Int64, s String) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') PARTITION BY part_key ORDER BY id SETTINGS allow_remote_fs_zero_copy_replication = 0"
$CLICKHOUSE_CLIENT -q "CREATE TABLE t_r2 (part_key Int64, id Int64, s String) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') PARTITION BY part_key ORDER BY id SETTINGS allow_remote_fs_zero_copy_replication = 0, max_replicated_fetches_network_bandwidth = 500000"

echo "The quorum is reached after the drop, before the replicas execute it"
$CLICKHOUSE_CLIENT -q "SYSTEM STOP FETCHES t_r2"
$CLICKHOUSE_CLIENT -q "INSERT INTO t_r1 $QUORUM_SETTINGS, insert_quorum_timeout = 0 VALUES (1, 1, '')" 2>&1 | grep -o -m1 'UNKNOWN_STATUS_OF_INSERT'
$CLICKHOUSE_CLIENT -q "
    SYSTEM SYNC REPLICA t_r2 PULL;
    SYSTEM STOP PULLING REPLICATION LOG t_r2;
    SYSTEM STOP REPLICATION QUEUES t_r1;
    ALTER TABLE t_r1 DROP PARTITION 1 SETTINGS alter_sync = 0;
    SYSTEM START FETCHES t_r2;
"
wait_for "$(last_part_contains 1_0_0_0)"
echo "last_part before the drop is executed: $($CLICKHOUSE_CLIENT -q "$(last_part_contains 1_0_0_0)")"
$CLICKHOUSE_CLIENT -q "
    SYSTEM START PULLING REPLICATION LOG t_r2;
    SYSTEM START REPLICATION QUEUES t_r1;
    SYSTEM SYNC REPLICA t_r1;
    SYSTEM SYNC REPLICA t_r2;
"
echo "last_part after the drop is executed: $($CLICKHOUSE_CLIENT -q "$(last_part_contains 1_0_0_0)")"
echo "r1: $(sequential_count t_r1 1)"
echo "r2: $(sequential_count t_r2 1)"

echo "The quorum is failed while the part is being fetched"
# The fetch takes about 5 seconds. Another attempt is needed only if it finishes before the drop.
for p in {2..11}; do
    part="${p}_0_0_0"
    $CLICKHOUSE_CLIENT -q "SYSTEM STOP FETCHES t_r2"
    insert_result=$($CLICKHOUSE_CLIENT -q "INSERT INTO t_r1 $QUORUM_SETTINGS, insert_quorum_timeout = 0 SELECT $p, number, randomString(1000) FROM numbers(3000)" 2>&1 | grep -o -m1 'UNKNOWN_STATUS_OF_INSERT')
    $CLICKHOUSE_CLIENT -q "
        SYSTEM SYNC REPLICA t_r2 PULL;
        SYSTEM STOP PULLING REPLICATION LOG t_r2;
        SYSTEM START FETCHES t_r2;
    "
    wait_for "
        SELECT (SELECT count() FROM system.replicated_fetches WHERE database = currentDatabase() AND table = 't_r2' AND result_part_name = '$part')
             + (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 't_r2' AND name = '$part') > 0"
    $CLICKHOUSE_CLIENT -q "ALTER TABLE t_r1 DROP PARTITION $p"

    overlap=$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.zookeeper WHERE path = '$KEEPER_PATH/quorum/failed_parts' AND name = '$part'")
    [ "$overlap" = 1 ] && break

    $CLICKHOUSE_CLIENT -q "
        SYSTEM START PULLING REPLICATION LOG t_r2;
        SYSTEM SYNC REPLICA t_r1;
        SYSTEM SYNC REPLICA t_r2;
    "
done
echo "$insert_result"
echo "failed during the fetch: $overlap"

wait_for "SELECT count() = 0 FROM system.replication_queue WHERE database = currentDatabase() AND table = 't_r2'"
echo "r2 has the part: $($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.zookeeper WHERE path = '$KEEPER_PATH/replicas/r2/parts' AND name = '$part'")"
echo "r2: $(sequential_count t_r2 "$p")"

$CLICKHOUSE_CLIENT -q "
    SYSTEM START PULLING REPLICATION LOG t_r2;
    SYSTEM SYNC REPLICA t_r1;
    SYSTEM SYNC REPLICA t_r2;
"
$CLICKHOUSE_CLIENT -q "INSERT INTO t_r1 $QUORUM_SETTINGS VALUES ($p, 42, 'after')"
for r in r1 r2; do
    $CLICKHOUSE_CLIENT -q "SELECT '$r', id, s FROM t_$r ORDER BY ALL SETTINGS select_sequential_consistency = 1"
done

$CLICKHOUSE_CLIENT -q "DROP TABLE t_r1; DROP TABLE t_r2"
