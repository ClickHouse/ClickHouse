#!/usr/bin/env bash
# Tags: replica

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A part that waits for its quorum must not wait forever, if the replica that should have fetched it is replaced, or if the part is dropped.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t"

function create()
{
    $CLICKHOUSE_CLIENT -q "CREATE TABLE $1 (x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t', '$1') ORDER BY x"
}

function insert_without_quorum()
{
    $CLICKHOUSE_CLIENT -q "INSERT INTO TABLE writer SETTINGS insert_quorum = 2, insert_quorum_parallel = 1, insert_quorum_timeout = 1000 VALUES ($1)" 2>&1 \
        | grep -o -m1 "UNKNOWN_STATUS_OF_INSERT"
}

function wait_for_no_pending_quorum()
{
    for _ in {1..600}
    do
        [[ $($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.zookeeper WHERE path = '$path/quorum/parallel'") == "0" ]] && return
        sleep 0.1
    done
    echo "Timeout: the quorum is still pending"
}

create writer
create other
$CLICKHOUSE_CLIENT -q "SYSTEM STOP FETCHES other"
insert_without_quorum 1
$CLICKHOUSE_CLIENT -q "DROP TABLE other SYNC"
create new
$CLICKHOUSE_CLIENT -q "SYSTEM SYNC REPLICA new"
wait_for_no_pending_quorum
$CLICKHOUSE_CLIENT -q "SELECT 'replaced', x FROM new"

$CLICKHOUSE_CLIENT -q "SYSTEM STOP FETCHES new"
insert_without_quorum 2
$CLICKHOUSE_CLIENT -q "TRUNCATE TABLE writer"
wait_for_no_pending_quorum
$CLICKHOUSE_CLIENT -q "SELECT 'dropped', count() FROM writer"

$CLICKHOUSE_CLIENT -q "SELECT 'failed', count() FROM system.zookeeper WHERE path = '$path/quorum/failed_parts'"

# `MOVE PARTITION` on a replica that has not fetched the part does not move its rows, so the insert must not succeed.
$CLICKHOUSE_CLIENT -q "CREATE TABLE target (x UInt64) ENGINE = ReplicatedMergeTree('$path/target', '1') ORDER BY x"
$CLICKHOUSE_CLIENT -q "INSERT INTO TABLE writer SETTINGS insert_quorum = 2, insert_quorum_parallel = 1, insert_quorum_timeout = 60000 VALUES (3)" 2>&1 \
    | grep -o -m1 "UNKNOWN_STATUS_OF_INSERT" &
for _ in {1..600}
do
    [[ $($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.zookeeper WHERE path = '$path/quorum/parallel'") == "1" ]] && break
    sleep 0.1
done
$CLICKHOUSE_CLIENT -q "ALTER TABLE new MOVE PARTITION tuple() TO TABLE target"
wait
$CLICKHOUSE_CLIENT -q "SELECT 'moved', count() FROM target"

$CLICKHOUSE_CLIENT -q "DROP TABLE target SYNC"
$CLICKHOUSE_CLIENT -q "DROP TABLE new SYNC"
$CLICKHOUSE_CLIENT -q "DROP TABLE writer SYNC"
