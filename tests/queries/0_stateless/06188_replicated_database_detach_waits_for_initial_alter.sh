#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-parallel: the `database_replicated_pause_before_initial_query_execution` failpoint fires globally,
#   it would pause (or be consumed by) a DDL query of another `Replicated` database.

# `DETACH DATABASE` waits for the initial DDL queries that the DDL worker has already admitted: they commit
# their metadata with a digest check, which must not see the table map that the detach empties.
# An `ALTER` of a `ReplicatedMergeTree` table with `alter_sync = 1` waits until the table executes its
# `ALTER_METADATA` entry, which requires an active DDL worker of the database (`canExecuteReplicatedMetadataAlter`).
# The detach must not stop the worker before such a query finishes, otherwise both queries wait for each other.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

DB="rdb_${CLICKHOUSE_TEST_UNIQUE_NAME}"
ZK_PATH="/test/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
FAILPOINT="database_replicated_pause_before_initial_query_execution"
DETACH_QUERY_ID="detach_${CLICKHOUSE_TEST_UNIQUE_NAME}"

function cleanup()
{
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT $FAILPOINT" >/dev/null 2>&1 ||:
    $CLICKHOUSE_CLIENT --query "ATTACH DATABASE IF NOT EXISTS ${DB}" >/dev/null 2>&1 ||:
    $CLICKHOUSE_CLIENT --query "DROP DATABASE IF EXISTS ${DB} SYNC" >/dev/null 2>&1 ||:
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT --query "CREATE DATABASE ${DB} ENGINE = Replicated('${ZK_PATH}', 'shard1', 'replica1')"
$CLICKHOUSE_CLIENT --distributed_ddl_output_mode=none --query "CREATE TABLE ${DB}.t (x UInt64) ENGINE = ReplicatedMergeTree ORDER BY x"

# Hold the initial `ALTER` after the DDL worker has admitted it, before it executes.
$CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT $FAILPOINT"
$CLICKHOUSE_CLIENT --alter_sync 1 --distributed_ddl_output_mode=none --query "ALTER TABLE ${DB}.t ADD COLUMN y UInt64" &
alter_pid=$!
$CLICKHOUSE_CLIENT --query "SYSTEM WAIT FAILPOINT $FAILPOINT PAUSE"

$CLICKHOUSE_CLIENT --query_id "$DETACH_QUERY_ID" --query "DETACH DATABASE ${DB}" &
detach_pid=$!

# The detach has to wait for the paused `ALTER`, with the tables still attached.
for _ in $(seq 1 600); do
    [ "$($CLICKHOUSE_CLIENT --query "SELECT count() FROM system.processes WHERE query_id = '$DETACH_QUERY_ID'")" = 1 ] && break
    sleep 0.1
done
sleep 2
$CLICKHOUSE_CLIENT --query "SELECT 'detach is waiting', count() FROM system.processes WHERE query_id = '$DETACH_QUERY_ID'"
$CLICKHOUSE_CLIENT --query "SELECT 'tables', count() FROM system.tables WHERE database = '${DB}'"

# The `ALTER` finishes, including the wait for its `ALTER_METADATA` entry, and then the detach proceeds.
$CLICKHOUSE_CLIENT --query "SYSTEM NOTIFY FAILPOINT $FAILPOINT"
wait $alter_pid && echo "alter succeeded"
wait $detach_pid && echo "detach succeeded"

$CLICKHOUSE_CLIENT --query "ATTACH DATABASE ${DB}"
$CLICKHOUSE_CLIENT --query "SELECT name FROM system.columns WHERE database = '${DB}' AND table = 't' ORDER BY name"
