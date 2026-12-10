#!/usr/bin/env bash
# Tags: zookeeper, long

# Concurrent MOVE PARTITION TO TABLE between ReplicatedMergeTree tables in a cycle must not deadlock on their parts locks.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# A deadlocked table cannot be dropped, so the tables are kept out of the test database that the runner drops.
$CLICKHOUSE_CLIENT -q "CREATE DATABASE $CLICKHOUSE_DATABASE_1"

for t in t_a t_b t_c; do
    $CLICKHOUSE_CLIENT -q "CREATE TABLE $CLICKHOUSE_DATABASE_1.$t (p UInt64, k UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/$t', '1') PARTITION BY p ORDER BY k"
done

$CLICKHOUSE_CLIENT -q "INSERT INTO $CLICKHOUSE_DATABASE_1.t_a SELECT 1 + number % 60, number FROM numbers(600)"
$CLICKHOUSE_CLIENT -q "INSERT INTO $CLICKHOUSE_DATABASE_1.t_b SELECT 101 + number % 60, number FROM numbers(600)"
$CLICKHOUSE_CLIENT -q "INSERT INTO $CLICKHOUSE_DATABASE_1.t_c SELECT 201 + number % 60, number FROM numbers(600)"

# move_thread <src> <dst> <partition offset> <first p>: moves partitions offset+p for p = first, first+3, ... <= 60
function move_thread()
{
    local TIMELIMIT=$((SECONDS+TIMEOUT))
    for p in $(seq "$4" 3 60)
    do
        [ $SECONDS -lt "$TIMELIMIT" ] || break
        # The client waits for a deadlocked query forever.
        timeout 60 $CLICKHOUSE_CLIENT --alter_sync 0 -q "ALTER TABLE $CLICKHOUSE_DATABASE_1.$1 MOVE PARTITION $(($3 + p)) TO TABLE $CLICKHOUSE_DATABASE_1.$2"
    done
}

TIMEOUT=20

for i in 1 2 3; do
    move_thread t_c t_a 200 $i 2>/dev/null &
    move_thread t_a t_b 0 $i 2>/dev/null &
    move_thread t_b t_a 100 $i 2>/dev/null &
done

wait

# A deadlocked query keeps running after its client is gone.
DEADLINE=$((SECONDS + 60))
while [ "$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.processes WHERE current_database = currentDatabase() AND query_kind = 'Alter'")" != 0 ]; do
    if [ $SECONDS -ge $DEADLINE ]; then
        echo 'MOVE PARTITION queries are deadlocked'
        exit 1
    fi
    sleep 1
done

$CLICKHOUSE_CLIENT -q "DROP DATABASE $CLICKHOUSE_DATABASE_1"

echo 'ok'
