#!/usr/bin/env bash
# Tags: replica, no-parallel

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# An insert waits for a quorum, and the only replica that has the part is lost. A new replica must not put an empty part in its place:
# others would fetch that, the quorum would be reached, and a repeated insert would be deduplicated against data that does not exist.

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

create lost
create other
insert="INSERT INTO TABLE lost SETTINGS insert_quorum = 2, insert_quorum_parallel = 1"

$CLICKHOUSE_CLIENT -q "$insert VALUES (1)"
$CLICKHOUSE_CLIENT -q "SYSTEM STOP FETCHES other"
$CLICKHOUSE_CLIENT -q "$insert, insert_quorum_timeout = 1000 VALUES (2)" 2>&1 | grep -o -m1 "UNKNOWN_STATUS_OF_INSERT"
wait_for "SELECT count() = 1 FROM system.replication_queue WHERE database = currentDatabase() AND table = 'other'"

$CLICKHOUSE_CLIENT -q "DETACH TABLE lost"
$CLICKHOUSE_CLIENT -q "SYSTEM DROP REPLICA 'lost' FROM ZKPATH '$path'"

create new
# It has tried to get the part.
wait_for "SELECT count() = 0 OR max(num_tries) > 0 FROM system.replication_queue WHERE database = currentDatabase() AND table = 'new' AND new_part_name = 'all_1_1_0'"
$CLICKHOUSE_CLIENT -q "SYSTEM START FETCHES other"
wait_for "SELECT count() = 0 FROM system.zookeeper WHERE path = '$path/quorum/parallel'"

$CLICKHOUSE_CLIENT -q "SYSTEM SYNC REPLICA new"

echo "failed quorum: $($CLICKHOUSE_CLIENT -q "SELECT name FROM system.zookeeper WHERE path = '$path/quorum/failed_parts'")"

$CLICKHOUSE_CLIENT -q "INSERT INTO TABLE new SETTINGS insert_quorum = 2, insert_quorum_parallel = 1 VALUES (2)"
$CLICKHOUSE_CLIENT -q "SELECT 'after a retry', x FROM new ORDER BY x"

$CLICKHOUSE_CLIENT -q "DROP TABLE new SYNC"
$CLICKHOUSE_CLIENT -q "DROP TABLE other SYNC"
