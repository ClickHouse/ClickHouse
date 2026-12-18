#!/usr/bin/env bash
# Tags: zookeeper, no-replicated-database, no-shared-merge-tree
# ^ no-replicated-database: the test creates the replicas itself, with explicit Keeper paths.
#   no-shared-merge-tree: the rule is run by `StorageMergeTree` and `StorageReplicatedMergeTree` only.

# One replica at a time runs `TTL ... TO TABLE` on `ReplicatedMergeTree`, so each partition is moved once.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

CLIENT="$CLICKHOUSE_CLIENT --enable_ttl_to_table=1"

# Waits at most 60 seconds for a query to return a value.
function wait_for()
{
    for _ in {1..120}; do
        [ "$($CLICKHOUSE_CLIENT -q "$1")" == "$2" ] && return
        sleep 0.5
    done
    echo "Timeout waiting for '$1' to return '$2'"
}

function sync_all()
{
    $CLICKHOUSE_CLIENT -q "
        SYSTEM SYNC REPLICA src_r1; SYSTEM SYNC REPLICA src_r2;
        SYSTEM SYNC REPLICA dst_r1; SYSTEM SYNC REPLICA dst_r2;"
}

function contents()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT 'dst_r1', groupArraySorted(100)(x) FROM dst_r1;
        SELECT 'dst_r2', groupArraySorted(100)(x) FROM dst_r2;
        SELECT 'src_r1', groupArraySorted(100)(x) FROM src_r1;
        SELECT 'src_r2', groupArraySorted(100)(x) FROM src_r2;"
}

ZK_SRC="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/ttl_src"

$CLIENT -q "
    CREATE TABLE dst_r1 (d Date, x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/ttl_dst', 'r1') PARTITION BY toYYYYMM(d) ORDER BY x;
    CREATE TABLE dst_r2 (d Date, x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/ttl_dst', 'r2') PARTITION BY toYYYYMM(d) ORDER BY x;
    CREATE TABLE src_r1 (d Date, x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/ttl_src', 'r1') PARTITION BY d ORDER BY x
        TTL d + INTERVAL 1 DAY TO TABLE dst_r1;
    CREATE TABLE src_r2 (d Date, x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/ttl_src', 'r2') PARTITION BY d ORDER BY x
        TTL d + INTERVAL 1 DAY TO TABLE dst_r1;
    SYSTEM STOP MOVES src_r1;
    SYSTEM STOP MOVES src_r2;
    INSERT INTO src_r1 VALUES ('2020-01-01', 1), ('2020-01-02', 2), ('2020-02-03', 3), (today() + 1000, 4);
    SYSTEM SYNC REPLICA src_r2;
    SYSTEM START MOVES src_r1;
    SYSTEM START MOVES src_r2;
"

echo "each expired partition is in the destination once"
wait_for "SELECT count() FROM dst_r1" 3
sync_all
contents

echo "one replica runs the rule"
executor=$($CLICKHOUSE_CLIENT -q "SELECT value FROM system.zookeeper WHERE path = '$ZK_SRC' AND name = 'ttl_to_table_executor'")
echo "$executor" | grep -c -E '^r[12]$'
other=r1
[ "$executor" == "r1" ] && other=r2

echo "the other replica runs it when that one is detached"
$CLICKHOUSE_CLIENT -q "DETACH TABLE src_$executor"
$CLIENT -q "SYSTEM STOP MOVES src_$other; INSERT INTO src_$other VALUES ('2020-03-05', 5); SYSTEM START MOVES src_$other"
wait_for "SELECT count() FROM dst_r1" 4
$CLICKHOUSE_CLIENT -q "SELECT value = '$other' FROM system.zookeeper WHERE path = '$ZK_SRC' AND name = 'ttl_to_table_executor'"
$CLICKHOUSE_CLIENT -q "ATTACH TABLE src_$executor"
sync_all
contents
