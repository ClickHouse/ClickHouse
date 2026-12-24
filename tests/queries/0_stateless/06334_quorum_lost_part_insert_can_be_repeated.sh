#!/usr/bin/env bash
# Tags: replica, no-parallel

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The only replica with a part is lost before the quorum of the part, and the queue entry comes from an older version that did not
# write the quorum to it. The insert has failed, so its rows must be stored when the client repeats it.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t"

function create()
{
    $CLICKHOUSE_CLIENT -q "CREATE TABLE $1 (x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t', '$1') ORDER BY x"
}

create lost
create other
$CLICKHOUSE_CLIENT -q "INSERT INTO other VALUES (1)"
$CLICKHOUSE_CLIENT -q "SYSTEM SYNC REPLICA lost"
$CLICKHOUSE_CLIENT -q "SYSTEM STOP FETCHES other"
$CLICKHOUSE_CLIENT -q "INSERT INTO lost SETTINGS insert_quorum = 2, insert_quorum_parallel = 1, insert_quorum_timeout = 1000 VALUES (2)" 2>&1 \
    | grep -o -m1 "UNKNOWN_STATUS_OF_INSERT"
$CLICKHOUSE_CLIENT -q "SYSTEM SYNC REPLICA other PULL"
$CLICKHOUSE_CLIENT -q "DETACH TABLE other SYNC"
$CLICKHOUSE_CLIENT -q "DETACH TABLE lost SYNC"

queue="$path/replicas/other/queue"
entry=$($CLICKHOUSE_CLIENT -q "SELECT name FROM system.zookeeper WHERE path = '$queue'")
value=$($CLICKHOUSE_CLIENT -q "SELECT replaceOne(value, 'quorum: 2\n', '') FROM system.zookeeper WHERE path = '$queue' FORMAT TSVRaw")
[[ $value == *quorum* ]] && echo "The entry still has the quorum"
$CLICKHOUSE_KEEPER_CLIENT -q "set '$queue/$entry' '$value
'"

$CLICKHOUSE_CLIENT -q "SYSTEM DROP REPLICA 'lost' FROM ZKPATH '$path'"
$CLICKHOUSE_CLIENT -q "ATTACH TABLE other"
for _ in {1..1200}
do
    [[ $($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.zookeeper WHERE path = '$path/quorum/parallel'") == "0" ]] && break
    sleep 0.1
done
$CLICKHOUSE_CLIENT -q "INSERT INTO other VALUES (2)"
$CLICKHOUSE_CLIENT -q "SELECT x FROM other ORDER BY x"
$CLICKHOUSE_CLIENT -q "DROP TABLE other SYNC"
