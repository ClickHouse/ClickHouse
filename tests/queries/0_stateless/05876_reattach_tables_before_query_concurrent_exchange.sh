#!/usr/bin/env bash
# Tags: no-replicated-database, no-ordinary-database, no-parallel, no-fasttest
# Tag no-replicated-database: tables of `Replicated` databases are not reattached.
# Tag no-ordinary-database: `EXCHANGE TABLES` requires an `Atomic` database.
# Tags no-parallel, no-fasttest: the failpoint is server-global state.

# `reattach_tables_before_query_execution_probability` must detach the same table that it has checked:
# a concurrent `EXCHANGE TABLES` must not put a `Memory` table under the checked name, which would lose its rows.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FP=reattach_tables_pause_before_detach

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FP" 2>/dev/null
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE a (x UInt64) ENGINE = MergeTree ORDER BY x;
    CREATE TABLE b (x UInt64) ENGINE = Memory;
    INSERT INTO b VALUES (1), (2), (3);
"

$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT $FP"

# The hook pauses after checking `a`, before detaching it.
$CLICKHOUSE_CLIENT --reattach_tables_before_query_execution_probability 1 -q "SELECT 'query'" &
query_pid=$!

timeout 60 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT $FP PAUSE"

# `a` is detached already or not yet when `EXCHANGE` gets its turn, it does not matter which, but it must not run in between.
$CLICKHOUSE_CLIENT -q "EXCHANGE TABLES a AND b" >/dev/null 2>&1 &
exchange_pid=$!

# Wait until `EXCHANGE` is running (and waiting for the hook) to resume the hook.
for _ in {1..600}
do
    [ "$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.processes WHERE query LIKE 'EXCHANGE TABLES a AND b%' AND current_database = currentDatabase()")" -ge 1 ] && break
    kill -0 $exchange_pid 2>/dev/null || break
    sleep 0.1
done

$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FP"

wait $query_pid
wait $exchange_pid

# The `Memory` table keeps its rows, whatever its name is now.
$CLICKHOUSE_CLIENT -q "SELECT (SELECT count() FROM a) + (SELECT count() FROM b)"
