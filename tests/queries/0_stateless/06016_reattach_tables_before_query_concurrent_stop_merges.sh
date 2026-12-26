#!/usr/bin/env bash
# Tags: no-replicated-database, no-parallel, no-fasttest, no-random-detach
# Tag no-replicated-database: tables of `Replicated` databases are not reattached.
# Tags no-parallel, no-fasttest: the failpoint is server-global state.
# Tag no-random-detach: the test sets `reattach_tables_before_query_execution_probability` itself.

# `reattach_tables_before_query_execution_probability` must keep an action lock taken by a concurrent `SYSTEM STOP MERGES`
# after the table was checked and before it was detached: the lock is carried over to the reattached table.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

HOOK_OUT="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_hook.out"

FP=reattach_tables_pause_before_detach

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FP" 2>/dev/null
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t (x UInt64) ENGINE = MergeTree ORDER BY x;
    INSERT INTO t VALUES (1);
    INSERT INTO t VALUES (2);
"

$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT $FP"

# The hook pauses after checking `t`, before detaching it.
function run_hook()
{
    $CLICKHOUSE_CLIENT --reattach_tables_before_query_execution_probability 1 -q "SELECT 'query'" > "$HOOK_OUT"
}

# The hook skips a table which it finds in use (e.g. by a background task of the server), and then it does not
# reach the failpoint and finishes at once. Repeat the query until it pauses at the failpoint.
# Sets `hook_pid` to the process of the paused query.
function start_paused_hook()
{
    timeout 120 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT $FP PAUSE" &
    local wait_pid=$!
    for _ in {1..100}
    do
        run_hook &
        hook_pid=$!
        while kill -0 $hook_pid 2>/dev/null && kill -0 $wait_pid 2>/dev/null
        do
            sleep 0.1
        done
        kill -0 $wait_pid 2>/dev/null || break
        wait $hook_pid
    done
    wait $wait_pid
}

start_paused_hook

$CLICKHOUSE_CLIENT -q "SYSTEM STOP MERGES t"

$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FP"

wait $hook_pid
cat "$HOOK_OUT"

# The merges are still stopped.
$CLICKHOUSE_CLIENT -q "OPTIMIZE TABLE t FINAL SETTINGS optimize_throw_if_noop = 1" 2>&1 | grep -o -m1 "ABORTED"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active"

$CLICKHOUSE_CLIENT -q "SYSTEM START MERGES t"
