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
wait_for "SELECT count() FROM src_r1" 1
wait_for "SELECT count() FROM src_r2" 1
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
wait_for "SELECT count() FROM src_$other" 1
$CLICKHOUSE_CLIENT -q "SELECT value = '$other' FROM system.zookeeper WHERE path = '$ZK_SRC' AND name = 'ttl_to_table_executor'"
$CLICKHOUSE_CLIENT -q "ATTACH TABLE src_$executor"
$CLICKHOUSE_CLIENT -q "SYSTEM SYNC REPLICA src_$executor"
wait_for "SELECT count() FROM src_$executor" 1
sync_all
contents

echo "a partition is not moved while the executor still has to fetch a part of it"
# 6 is a pending GET_PART of the executor in partition 20200401, which is scanned before 20200402.
# The executor syncs before its fetches stop, because the GET_PART entries of its own inserts wait for fetches too.
$CLICKHOUSE_CLIENT -q "
    SYSTEM STOP MOVES src_r1;
    SYSTEM STOP MOVES src_r2;
    INSERT INTO src_$other VALUES ('2020-04-01', 7), ('2020-04-02', 8);
    SYSTEM SYNC REPLICA src_$other;
    SYSTEM STOP FETCHES src_$other;
    INSERT INTO src_$executor VALUES ('2020-04-01', 6);
    SYSTEM SYNC REPLICA src_$other PULL;
    SYSTEM START MOVES src_$other;
"
wait_for "SELECT has(groupArray(x), 8) FROM dst_r1" 1
$CLICKHOUSE_CLIENT -q "SELECT has(groupArray(x), 6), has(groupArray(x), 7) FROM dst_r1"
$CLICKHOUSE_CLIENT -q "SYSTEM START FETCHES src_$other"
wait_for "SELECT count() FROM dst_r1 WHERE x IN (6, 7, 8)" 3
wait_for "SELECT count() FROM src_$executor" 1
sync_all
contents

echo "a partition is not moved while the executor still has to drop a part of it"
$CLICKHOUSE_CLIENT -q "
    SYSTEM STOP MOVES src_r1;
    SYSTEM STOP MOVES src_r2;
    INSERT INTO src_$other VALUES ('2020-07-01', 12), ('2020-07-02', 13);
    SYSTEM SYNC REPLICA src_$other;
    SYSTEM SYNC REPLICA src_$executor;
    SYSTEM STOP REPLICATION QUEUES src_$other;
"
part=$($CLICKHOUSE_CLIENT -q "SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'src_$executor' AND active AND partition_id = '20200701'")
$CLICKHOUSE_CLIENT -q "
    ALTER TABLE src_$executor DROP PART '$part' SETTINGS alter_sync = 1;
    SYSTEM SYNC REPLICA src_$other PULL;
    SYSTEM START MOVES src_$other;
"
wait_for "SELECT has(groupArray(x), 13) FROM dst_r1" 1
$CLICKHOUSE_CLIENT -q "SELECT has(groupArray(x), 12) FROM dst_r1"
$CLICKHOUSE_CLIENT -q "SYSTEM START REPLICATION QUEUES src_$other"
wait_for "SELECT count() FROM src_$executor" 1
sync_all
contents

echo "a rule added by ALTER runs on ReplicatedMergeTree"
$CLIENT -q "
    CREATE TABLE alt_r1 (d Date, x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/ttl_alt', 'r1') PARTITION BY d ORDER BY x;
    CREATE TABLE alt_r2 (d Date, x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/ttl_alt', 'r2') PARTITION BY d ORDER BY x;
    INSERT INTO alt_r1 VALUES ('2020-08-01', 14);
    SYSTEM SYNC REPLICA alt_r2;
    ALTER TABLE alt_r1 MODIFY TTL d + INTERVAL 1 DAY TO TABLE dst_r1 SETTINGS alter_sync = 2;
"
wait_for "SELECT count() FROM dst_r1 WHERE x = 14" 1
wait_for "SELECT count() FROM alt_r1" 0
wait_for "SELECT count() FROM alt_r2" 0
$CLICKHOUSE_CLIENT -q "SYSTEM SYNC REPLICA dst_r1; SYSTEM SYNC REPLICA dst_r2; SELECT count() FROM dst_r1 WHERE x = 14; SELECT count() FROM dst_r2 WHERE x = 14"

echo "the destination is not a replica of the table"
$CLIENT -q "
    CREATE TABLE self_r1 (d Date, x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/ttl_self', 'r1') PARTITION BY d ORDER BY x;
    CREATE TABLE self_r2 (d Date, x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/ttl_self', 'r2') PARTITION BY d ORDER BY x;
"
$CLIENT -q "ALTER TABLE self_r1 MODIFY TTL d + INTERVAL 1 DAY TO TABLE self_r2" 2>&1 | grep -o -m1 'BAD_ARGUMENTS'

$CLICKHOUSE_CLIENT -q "
    DROP TABLE alt_r1 SYNC; DROP TABLE alt_r2 SYNC; DROP TABLE src_r1 SYNC; DROP TABLE src_r2 SYNC;
    DROP TABLE dst_r1 SYNC; DROP TABLE dst_r2 SYNC; DROP TABLE self_r1 SYNC; DROP TABLE self_r2 SYNC;
"
