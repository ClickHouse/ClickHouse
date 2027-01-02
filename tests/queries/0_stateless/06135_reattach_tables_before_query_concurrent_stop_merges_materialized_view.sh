#!/usr/bin/env bash
# Tags: no-replicated-database, no-parallel, no-fasttest, no-random-detach
# Tag no-replicated-database: tables of `Replicated` databases are not reattached.
# Tags no-parallel, no-fasttest: the failpoint is server-global state.
# Tag no-random-detach: the test sets `reattach_tables_before_query_execution_probability` itself. A random reattachment
# of the client that waits for the failpoint would pause it at the failpoint instead of the intended query.

# `reattach_tables_before_query_execution_probability` must keep `SYSTEM STOP MERGES mv` issued after the inner table
# of `mv` was checked and before it was detached: the lock is kept under `mv` and is carried over to the reattached
# inner table.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

HOOK_OUT="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_hook.out"
HOOK_LOG="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_hook.log"

FP=reattach_tables_pause_before_detach

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FP" 2>/dev/null
}
trap cleanup EXIT

# The source table is in another database, so that the hook sees only `mv` and its inner table, and the inner table comes first.
$CLICKHOUSE_CLIENT -q "
    DROP DATABASE IF EXISTS $CLICKHOUSE_DATABASE_1;
    CREATE DATABASE $CLICKHOUSE_DATABASE_1;
    CREATE TABLE $CLICKHOUSE_DATABASE_1.src (x UInt64) ENGINE = MergeTree ORDER BY x;
    CREATE MATERIALIZED VIEW mv ENGINE = MergeTree ORDER BY x AS SELECT x FROM $CLICKHOUSE_DATABASE_1.src;
"

# The hook pauses after checking a table, before detaching it.
function run_hook()
{
    # --allow_repeated_settings: $CLICKHOUSE_CLIENT already passes --send_logs_level.
    $CLICKHOUSE_CLIENT --allow_repeated_settings --send_logs_level=test \
        --reattach_tables_before_query_execution_probability 1 -q "SELECT 'query'" > "$HOOK_OUT" 2> "$HOOK_LOG"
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

# If the hook finds the inner table in use, it skips it and pauses at `mv` instead.
# Repeat until the inner table is the one which was reattached while `SYSTEM STOP MERGES mv` ran.
for _ in {1..10}
do
    $CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT $FP"
    start_paused_hook
    $CLICKHOUSE_CLIENT -q "SYSTEM STOP MERGES mv"
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FP"
    wait $hook_pid
    grep -q 'Reattached table .*\.inner' "$HOOK_LOG" && break
    $CLICKHOUSE_CLIENT -q "SYSTEM START MERGES mv"
done
cat "$HOOK_OUT"
echo "inner table reattached: $(grep -c 'Reattached table .*\.inner' "$HOOK_LOG")"

$CLICKHOUSE_CLIENT -q "INSERT INTO $CLICKHOUSE_DATABASE_1.src VALUES (1)"
$CLICKHOUSE_CLIENT -q "INSERT INTO $CLICKHOUSE_DATABASE_1.src VALUES (2)"

# The merges are still stopped.
$CLICKHOUSE_CLIENT -q "OPTIMIZE TABLE mv FINAL SETTINGS optimize_throw_if_noop = 1" 2>&1 | grep -o -m1 "ABORTED"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table LIKE '.inner%' AND active"

$CLICKHOUSE_CLIENT -q "SYSTEM START MERGES mv"
$CLICKHOUSE_CLIENT -q "DROP TABLE mv SYNC; DROP DATABASE $CLICKHOUSE_DATABASE_1"
rm -f "$HOOK_OUT" "$HOOK_LOG"
