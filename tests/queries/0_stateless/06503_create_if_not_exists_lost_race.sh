#!/usr/bin/env bash
# Tags: no-replicated-database, no-ordinary-database, no-parallel, no-fasttest
# Tag no-replicated-database: `CREATE TABLE ... CLONE AS` is not supported in a `Replicated` database.
# Tag no-ordinary-database: the table is populated under a temporary name only in an `Atomic` database.
# Tags no-parallel, no-fasttest: the failpoint is server-global state.

# `CREATE TABLE IF NOT EXISTS ... AS SELECT` and `... CLONE AS` do nothing if another query creates the table while they
# populate theirs. The unneeded table was dropped with an expired context, and the query failed with a logical error.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FP=create_or_replace_before_rename
trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FP" 2>/dev/null' EXIT

$CLICKHOUSE_CLIENT -q "CREATE TABLE src (x UInt64) ENGINE = MergeTree ORDER BY x; INSERT INTO src VALUES (1), (2)"

# If a query of another database takes the pause of the failpoint, the table is created before the race, and the
# output is the same.
function race()
{
    local table=$1
    local query=$2
    $CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT $FP"
    $CLICKHOUSE_CLIENT -q "$query" 2>&1 &
    local pid=$!
    $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT $FP PAUSE"
    $CLICKHOUSE_CLIENT -q "CREATE TABLE IF NOT EXISTS $table (x UInt64) ENGINE = MergeTree ORDER BY x"
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FP"
    wait $pid && echo "$table: OK"
}

race selected "CREATE TABLE IF NOT EXISTS selected ENGINE = MergeTree ORDER BY x AS SELECT * FROM src"
race cloned "CREATE TABLE IF NOT EXISTS cloned CLONE AS src"

$CLICKHOUSE_CLIENT -q "SELECT name FROM system.tables WHERE database = currentDatabase() ORDER BY name"
$CLICKHOUSE_CLIENT -q "DROP TABLE src, selected, cloned"
