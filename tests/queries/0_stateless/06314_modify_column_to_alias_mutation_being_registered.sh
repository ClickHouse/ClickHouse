#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest, no-replicated-database, no-shared-merge-tree
# MODIFY COLUMN to ALIAS is refused while a mutation has its version but is not registered yet, the pending DELETE keeps (1, 42).
# no-parallel: global fail point; plain MergeTree only, the replicated paths register differently.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT mt_pause_before_register_mutation"' EXIT

# $1: the type of the ALIAS.
function run_case()
{
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS t"
    $CLICKHOUSE_CLIENT -q "CREATE TABLE t (a Int32, b Int32) ENGINE = MergeTree ORDER BY a"
    $CLICKHOUSE_CLIENT -q "INSERT INTO t VALUES (1, 42), (2, 101)"
    $CLICKHOUSE_CLIENT -q "SYSTEM STOP MERGES t"

    $CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT mt_pause_before_register_mutation"
    $CLICKHOUSE_CLIENT -q "ALTER TABLE t DELETE WHERE b = 101 SETTINGS mutations_sync = 0" &
    $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT mt_pause_before_register_mutation PAUSE"
    $CLICKHOUSE_CLIENT -q "ALTER TABLE t MODIFY COLUMN b $1 ALIAS a + 100" 2>&1 | grep -o -m1 'BAD_ARGUMENTS'
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT mt_pause_before_register_mutation"
    wait

    $CLICKHOUSE_CLIENT -q "SYSTEM START MERGES t"
    $CLICKHOUSE_CLIENT -q "ALTER TABLE t DELETE WHERE a = -1 SETTINGS mutations_sync = 2"
    $CLICKHOUSE_CLIENT -q "SELECT a, b FROM t ORDER BY a"
    $CLICKHOUSE_CLIENT -q "ALTER TABLE t MODIFY COLUMN b $1 ALIAS a + 100"
    $CLICKHOUSE_CLIENT -q "SELECT a, b, toTypeName(b) FROM t ORDER BY a"
}

run_case Int64
run_case Int32

$CLICKHOUSE_CLIENT -q "DROP TABLE t"
