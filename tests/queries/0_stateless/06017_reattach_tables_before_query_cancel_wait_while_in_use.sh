#!/usr/bin/env bash
# Tags: no-replicated-database, no-ordinary-database, no-parallel, no-fasttest
# Tag no-replicated-database: tables of `Replicated` databases are not reattached.
# Tag no-ordinary-database: only an `Atomic` database lets a query keep using a detached table.
# Tags no-parallel, no-fasttest: the failpoint is server-global state.

# After the internal `DETACH`, `reattach_tables_before_query_execution_probability` waits until the detached table
# is no longer in use. If the outer query is killed during this wait while another query still uses the table,
# the table must be attached back once that query releases it, not left detached.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FP=reattach_tables_pause_before_detach
HOOK_QUERY_ID="${CLICKHOUSE_DATABASE}_hook"
READER_QUERY_ID="${CLICKHOUSE_DATABASE}_reader"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FP" 2>/dev/null
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t (x UInt64) ENGINE = MergeTree ORDER BY x;
    INSERT INTO t SELECT number FROM numbers(20);
"

$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT $FP"

# The hook pauses after checking `t` (it is idle), before detaching it.
$CLICKHOUSE_CLIENT --query_id "$HOOK_QUERY_ID" --reattach_tables_before_query_execution_probability 1 -q "SELECT 'query'" >/dev/null 2>&1 &
hook_pid=$!

timeout 60 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT $FP PAUSE"

# A slow reader starts using `t` after the check, so the hook has to wait for it after `DETACH`.
# `sleepEachRow` is inside the aggregate, so that the query is not answered from the column statistics without reading `t`.
# The rows can be read in one block, so allow sleeping for all of them in one block.
$CLICKHOUSE_CLIENT --query_id "$READER_QUERY_ID" -q "SELECT sum(x + sleepEachRow(0.5)) FROM t SETTINGS max_block_size = 1, max_threads = 1, function_sleep_max_microseconds_per_block = 30000000" >/dev/null 2>&1 &
reader_pid=$!

for _ in {1..600}
do
    [ "$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.processes WHERE query_id = '$READER_QUERY_ID' AND read_rows > 0")" -ge 1 ] && break
    sleep 0.1
done

$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FP"

# Kill the outer query while it waits for the reader to release the detached table.
for _ in {1..600}
do
    [ "$($CLICKHOUSE_CLIENT -q "EXISTS TABLE t")" = 0 ] && break
    kill -0 $hook_pid 2>/dev/null || break
    sleep 0.1
done
$CLICKHOUSE_CLIENT -q "KILL QUERY WHERE query_id = '$HOOK_QUERY_ID' ASYNC FORMAT Null"

wait $hook_pid
wait $reader_pid

$CLICKHOUSE_CLIENT -q "EXISTS TABLE t"
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(x) FROM t"
