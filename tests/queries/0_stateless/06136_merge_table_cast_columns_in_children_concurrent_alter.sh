#!/usr/bin/env bash
# Tags: shard, no-parallel, no-fasttest
# Tag no-parallel: this test WAITS on a process-global PAUSEABLE failpoint, so a concurrent
# instance pausing or resuming the same channel would break the synchronisation.
# Tag no-fasttest: a fail point is server-global state, so the test must run alone.

# With `merge_table_cast_columns_in_children`, `StorageMerge::getQueryProcessingStage` lets the children of a `Merge`
# table evaluate the query over an order-breaking conversion, here the `Int16` column of `z`, only when every child can
# evaluate it in the `Merge` types. A child altered after that decision and before its plan is built must fail the query
# with a request to retry, not return the type default of an expression: `a` loses the column `b`, or changes its type
# while the query spells the cast of `b` to its `Merge` type.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FP="storage_merge_create_children_plans_pause"
SETTINGS="SETTINGS enable_analyzer = 1, merge_table_cast_columns_in_children = 1"

function cleanup()
{
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT ${FP}" 2>/dev/null ||:
    wait 2>/dev/null ||:
}
trap cleanup EXIT

# Runs the query while the `ALTER` changes `a` before the child plans are built, then once more.
function run_with_alter()
{
    local alter=$1
    local query=$2

    $CLICKHOUSE_CLIENT -m --query "
        DROP TABLE IF EXISTS m;
        DROP TABLE IF EXISTS z;
        DROP TABLE IF EXISTS leaf;
        DROP TABLE IF EXISTS a;
        CREATE TABLE a (n UInt8, b Int64) ENGINE = Memory;
        INSERT INTO a VALUES (2, 20);
        CREATE TABLE leaf (n Int16, b Int64) ENGINE = Memory;
        INSERT INTO leaf VALUES (1, 10);
        CREATE TABLE z AS leaf ENGINE = Distributed(test_shard_localhost, currentDatabase(), leaf);
        CREATE TABLE m (n UInt8, b Int64) ENGINE = Merge(currentDatabase(), '^(a|z)\$');
    "

    $CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT ${FP}"
    $CLICKHOUSE_CLIENT --query "${query} ${SETTINGS}" > "${CLICKHOUSE_TMP}/06136_result.txt" 2> "${CLICKHOUSE_TMP}/06136_error.txt" &
    local select_pid=$!

    # Paused before the first child plan, after the stage is chosen. Bound the wait, so a query that never pauses fails
    # with a diagnostic instead of consuming the per-test timeout.
    if ! timeout 60 $CLICKHOUSE_CLIENT --query "SYSTEM WAIT FAILPOINT ${FP} PAUSE" > /dev/null 2>&1; then
        echo "FAIL: the query never paused before the first child plan"
    fi
    $CLICKHOUSE_CLIENT --query "${alter}"
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT ${FP}"
    wait "${select_pid}" ||:

    # Do not print the stderr contents: the harness may add `--send_logs_level`, so server log lines land there too.
    cat "${CLICKHOUSE_TMP}/06136_result.txt"
    grep -o -m1 'INCOMPATIBLE_COLUMNS' "${CLICKHOUSE_TMP}/06136_error.txt" ||:
    rm -f "${CLICKHOUSE_TMP}/06136_result.txt" "${CLICKHOUSE_TMP}/06136_error.txt"

    echo "-- retried"
    $CLICKHOUSE_CLIENT --query "${query} ${SETTINGS}"
}

echo "-- a child loses a column the Merge table declares"
run_with_alter "ALTER TABLE a DROP COLUMN b" "SELECT n, b + 1 FROM m ORDER BY n"

echo "-- a child changes the type of a column the query casts to its Merge type"
run_with_alter "ALTER TABLE a MODIFY COLUMN b Int32" "SELECT n, b, _CAST(b, 'Int64') FROM m ORDER BY n"

$CLICKHOUSE_CLIENT -m --query "
    DROP TABLE m;
    DROP TABLE z;
    DROP TABLE leaf;
    DROP TABLE a;
"
