#!/usr/bin/env bash
# Tags: replica

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A new replica copies the list of parts. If the only replica with a part is offline at that time, the quorum of the part must not fail:
# that replica would detach the part when it comes back.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t"

function create()
{
    $CLICKHOUSE_CLIENT -q "CREATE TABLE $1 (x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t', '$1') ORDER BY x"
}

function wait_for()
{
    for _ in {1..600}
    do
        [[ $($CLICKHOUSE_CLIENT -q "$1") == "1" ]] && return
        sleep 0.1
    done
    echo "Timeout: $1"
}

create writer
create other
$CLICKHOUSE_CLIENT -q "SYSTEM STOP FETCHES other"
$CLICKHOUSE_CLIENT -q "INSERT INTO TABLE writer SETTINGS insert_quorum = 2, insert_quorum_parallel = 1, insert_quorum_timeout = 1000 VALUES (1)" 2>&1 \
    | grep -o -m1 "UNKNOWN_STATUS_OF_INSERT"
$CLICKHOUSE_CLIENT -q "DROP TABLE other SYNC"
$CLICKHOUSE_CLIENT -q "DETACH TABLE writer SYNC"

create new
wait_for "SELECT count() = 1 AND max(num_tries) > 1 FROM system.replication_queue WHERE database = currentDatabase() AND table = 'new'"
$CLICKHOUSE_CLIENT -q "SELECT 'failed', count() FROM system.zookeeper WHERE path = '$path/quorum/failed_parts'"

$CLICKHOUSE_CLIENT -q "ATTACH TABLE writer"
wait_for "SELECT count() = 0 FROM system.zookeeper WHERE path = '$path/quorum/parallel'"
$CLICKHOUSE_CLIENT -q "SYSTEM SYNC REPLICA new"
$CLICKHOUSE_CLIENT -q "SELECT 'writer', x FROM writer"
$CLICKHOUSE_CLIENT -q "SELECT 'new', x FROM new"
$CLICKHOUSE_CLIENT -q "SELECT 'failed', count() FROM system.zookeeper WHERE path = '$path/quorum/failed_parts'"

$CLICKHOUSE_CLIENT -q "DROP TABLE new SYNC"
$CLICKHOUSE_CLIENT -q "DROP TABLE writer SYNC"
