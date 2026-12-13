#!/usr/bin/env bash
# Tags: shard, no-parallel, no-fasttest
# Tag no-parallel: this test WAITS on a process-global PAUSEABLE failpoint, so a concurrent
# instance pausing or resuming the same channel would break the synchronisation.

# With `merge_table_cast_columns_in_children`, `StorageMerge::getQueryProcessingStage` lets the children of a `Merge`
# table process the query over an order-breaking conversion only when every child can evaluate it in the `Merge` types,
# and then every child does. The tables can change after that decision and before the child plans are built. A child
# that can still evaluate the query in the `Merge` types must do so, even when the table whose conversion breaks the
# order is gone, and a child that no longer can must fail the query with a request to retry, not return the type
# default of an expression. So must a local table that starts matching the regexp of a `Merge` table with a filter of
# `additional_table_filters`, which only a `Distributed` child applies then, instead of skipping the filter.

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

function drop_tables()
{
    $CLICKHOUSE_CLIENT -m --query "
        DROP TABLE IF EXISTS m;
        DROP TABLE IF EXISTS z;
        DROP TABLE IF EXISTS leaf;
        DROP TABLE IF EXISTS a;
        DROP TABLE IF EXISTS old;
        DROP TABLE IF EXISTS first;
        DROP TABLE IF EXISTS first_leaf;
    "
}

# Creates the tables, runs the query while the change runs before the child plans are built, then, unless the fifth
# argument is 0, runs it once more. The rows are sorted, since a `UNION ALL` returns them in any order.
function run_with_change()
{
    local tables=$1
    local change=$2
    local query="$3 ${SETTINGS}${4:+, $4}"
    local retry=${5:-1}

    drop_tables
    $CLICKHOUSE_CLIENT -m --query "${tables}"

    $CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT ${FP}"
    $CLICKHOUSE_CLIENT --query "${query}" > "${CLICKHOUSE_TMP}/06136_result.txt" 2> "${CLICKHOUSE_TMP}/06136_error.txt" &
    local select_pid=$!

    # Paused before the first child plan, after the stage is chosen. Bound the wait, so a query that never pauses fails
    # with a diagnostic instead of consuming the per-test timeout.
    if ! timeout 60 $CLICKHOUSE_CLIENT --query "SYSTEM WAIT FAILPOINT ${FP} PAUSE" > /dev/null 2>&1; then
        echo "FAIL: the query never paused before the first child plan"
    fi
    $CLICKHOUSE_CLIENT -m --query "${change}"
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT ${FP}"
    wait "${select_pid}" ||:

    # Do not print the stderr contents: the harness may add `--send_logs_level`, so server log lines land there too.
    sort "${CLICKHOUSE_TMP}/06136_result.txt"
    grep -o -m1 'INCOMPATIBLE_COLUMNS' "${CLICKHOUSE_TMP}/06136_error.txt" ||:
    rm -f "${CLICKHOUSE_TMP}/06136_result.txt" "${CLICKHOUSE_TMP}/06136_error.txt"

    if [ "${retry}" = 1 ]; then
        echo "-- retried"
        $CLICKHOUSE_CLIENT --query "${query}" | sort
    fi
}

# In the first two cases, the conversion of `z`, `Int16` to `UInt8`, breaks the order.
echo "-- a child loses a column the Merge table declares"
run_with_change "
    CREATE TABLE a (n UInt8, b Int64) ENGINE = Memory;
    INSERT INTO a VALUES (2, 20);
    CREATE TABLE leaf (n Int16, b Int64) ENGINE = Memory;
    INSERT INTO leaf VALUES (1, 10);
    CREATE TABLE z AS leaf ENGINE = Distributed(test_shard_localhost, currentDatabase(), leaf);
    CREATE TABLE m (n UInt8, b Int64) ENGINE = Merge(currentDatabase(), '^(a|z)\$');
" "ALTER TABLE a DROP COLUMN b" "SELECT n, b + 1 FROM m ORDER BY n"

echo "-- a child changes the type of a column"
run_with_change "
    CREATE TABLE a (n UInt8, ts DateTime64(3, 'UTC')) ENGINE = Memory;
    INSERT INTO a VALUES (2, '2026-01-01 00:00:00.002');
    CREATE TABLE leaf (n Int16, ts DateTime64(3, 'UTC')) ENGINE = Memory;
    INSERT INTO leaf VALUES (1, '2026-01-01 00:00:00.001');
    CREATE TABLE z AS leaf ENGINE = Distributed(test_shard_localhost, currentDatabase(), leaf);
    CREATE TABLE m (n UInt8, ts DateTime64(3, 'UTC')) ENGINE = Merge(currentDatabase(), '^(a|z)\$');
" "ALTER TABLE a MODIFY COLUMN ts DateTime64(9, 'UTC')" "SELECT n, toString(ts) FROM m ORDER BY n"

# A `DROP TABLE` waits for a query that holds the table, so in the next cases the first branch of a `UNION ALL` pauses,
# after the stages of both branches are chosen and before the second one takes its tables. This relies on the planner
# building the plans of the branches in order: otherwise the `DROP TABLE` waits for the paused query until
# `lock_acquire_timeout`, and the test fails. The conversion of `old` breaks the order. The one of `z`, `DateTime` to
# `DateTime64(3)`, does not, but its shard must still filter in `DateTime64(3)`. Without `old`, no conversion breaks
# the order and the setting changes nothing, so these cases are not retried.
echo "-- the child whose conversion breaks the order is dropped"
run_with_change "
    CREATE TABLE first_leaf (x UInt64) ENGINE = Memory;
    INSERT INTO first_leaf VALUES (5);
    CREATE TABLE first (x UInt64) ENGINE = Merge(currentDatabase(), '^first_leaf\$');
    CREATE TABLE old (ts DateTime64(9, 'UTC')) ENGINE = Memory;
    INSERT INTO old VALUES ('2026-01-01 00:00:00.000250000');
    CREATE TABLE leaf (ts DateTime('UTC')) ENGINE = Memory;
    INSERT INTO leaf VALUES ('2026-01-01 00:00:00');
    CREATE TABLE z AS leaf ENGINE = Distributed(test_shard_localhost, currentDatabase(), leaf);
    CREATE TABLE m (ts DateTime64(3, 'UTC')) ENGINE = Merge(currentDatabase(), '^(old|z)\$');
" "DROP TABLE old SYNC" "
    SELECT sum(x) FROM first
    UNION ALL
    SELECT count() FROM m WHERE toString(ts) = '2026-01-01 00:00:00.000'
" "prefer_localhost_replica = 0, optimize_trivial_count_query = 0" 0

echo "-- the child whose conversion breaks the order is dropped, and another child loses a column"
run_with_change "
    CREATE TABLE first_leaf (n UInt8, b Int64) ENGINE = Memory;
    INSERT INTO first_leaf VALUES (5, 50);
    CREATE TABLE first (n UInt8, b Int64) ENGINE = Merge(currentDatabase(), '^first_leaf\$');
    CREATE TABLE old (n Int16, b Int64) ENGINE = Memory;
    INSERT INTO old VALUES (3, 30);
    CREATE TABLE a (n UInt8, b Int64) ENGINE = Memory;
    INSERT INTO a VALUES (2, 20);
    CREATE TABLE leaf (n UInt8, b Int64) ENGINE = Memory;
    INSERT INTO leaf VALUES (1, 10);
    CREATE TABLE z AS leaf ENGINE = Distributed(test_shard_localhost, currentDatabase(), leaf);
    CREATE TABLE m (n UInt8, b Int64) ENGINE = Merge(currentDatabase(), '^(old|a|z)\$');
" "
    DROP TABLE old SYNC;
    ALTER TABLE a DROP COLUMN b;
" "
    SELECT n, b + 1 FROM first
    UNION ALL
    SELECT n, b + 1 FROM m
" "" 0

# The conversion of `z`, `Int16` to `UInt8`, breaks the order, and `a` starts matching the regexp of `m`.
echo "-- a local table starts matching the regexp of a Merge table with a filter of additional_table_filters"
run_with_change "
    CREATE TABLE first_leaf (x UInt64) ENGINE = Memory;
    INSERT INTO first_leaf VALUES (5);
    CREATE TABLE first (x UInt64) ENGINE = Merge(currentDatabase(), '^first_leaf\$');
    CREATE TABLE leaf (n Int16) ENGINE = Memory;
    INSERT INTO leaf VALUES (1);
    CREATE TABLE z AS leaf ENGINE = Distributed(test_shard_localhost, currentDatabase(), leaf);
    CREATE TABLE m (n UInt8) ENGINE = Merge(currentDatabase(), '^(a|z)\$');
" "
    CREATE TABLE a (n UInt8) ENGINE = Memory;
    INSERT INTO a VALUES (2);
" "
    SELECT sum(x) FROM first
    UNION ALL
    SELECT count() FROM m
" "additional_table_filters = {'m': 'n < 2'}"

drop_tables
