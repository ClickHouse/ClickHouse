#!/usr/bin/env bash
# Tags: no-replicated-database, no-parallel, no-fasttest
# Tag no-replicated-database: tables of `Replicated` databases are not reattached.
# Tags no-parallel, no-fasttest: the failpoint is server-global state.

# `reattach_tables_before_query_execution_probability` must keep an action lock taken by a concurrent `SYSTEM STOP MERGES`
# after the table was checked and before it was detached: the lock is carried over to the reattached table.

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
    CREATE TABLE t (x UInt64) ENGINE = MergeTree ORDER BY x;
    INSERT INTO t VALUES (1);
    INSERT INTO t VALUES (2);
"

$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT $FP"

# The hook pauses after checking `t`, before detaching it.
$CLICKHOUSE_CLIENT --reattach_tables_before_query_execution_probability 1 -q "SELECT 'query'" &
query_pid=$!

timeout 60 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT $FP PAUSE"

$CLICKHOUSE_CLIENT -q "SYSTEM STOP MERGES t"

$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FP"

wait $query_pid

# The merges are still stopped.
$CLICKHOUSE_CLIENT -q "OPTIMIZE TABLE t FINAL SETTINGS optimize_throw_if_noop = 1" 2>&1 | grep -o -m1 "ABORTED"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active"

$CLICKHOUSE_CLIENT -q "SYSTEM START MERGES t"
