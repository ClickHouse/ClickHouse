#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest, no-replicated-database, no-shared-merge-tree, no-simple-replicated-merge-tree
# Tag no-simple-replicated-merge-tree: lightweight updates are not supported
# A one-shot server-global failpoint in `ReplicatedMergeTreeSink`: run alone, no replicated database.

# A lightweight `UPDATE` with `update_sequential_consistency` waits for inserting ops that allocated a
# block number below its own; nothing is pipeline-driven here, so the query status must be polled.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FP=rmt_commit_part_pause_before_multi
TABLE=t_lwu_cancel_wait_committing
ZK_TABLE="/zookeeper/$CLICKHOUSE_DATABASE/$TABLE"
WAIT_TIMEOUT_S=60

INSERT_QID=
INSERT_PID=
UPDATE_QID=
UPDATE_PID=

function fail()
{
    echo "$*" >&2
    exit 1
}

function cleanup()
{
    # Disarm first, as that also releases the parked insert; cancel by id and reap before the drop, so
    # a failed assertion leaves neither a parked writer nor an armed failpoint behind.
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT $FP" 2>/dev/null ||:
    if [[ -n "$UPDATE_QID" ]]; then
        $CLICKHOUSE_CLIENT --query "KILL QUERY WHERE query_id = '$UPDATE_QID' ASYNC" >/dev/null 2>&1 ||:
    fi
    if [[ -n "$INSERT_QID" ]]; then
        $CLICKHOUSE_CLIENT --query "KILL QUERY WHERE query_id = '$INSERT_QID' ASYNC" >/dev/null 2>&1 ||:
    fi
    wait 2>/dev/null ||:
    $CLICKHOUSE_CLIENT --query "DROP TABLE IF EXISTS $TABLE SYNC" 2>/dev/null ||:
}
trap cleanup EXIT

function block_number_nodes()
{
    $CLICKHOUSE_CLIENT --query "
        SELECT count() FROM system.zookeeper
        WHERE path = '$ZK_TABLE/block_numbers/all' AND startsWith(name, 'block-')"
}

# Blocks until the partition has exactly $1 block number nodes, which is how the test observes where
# a query got to instead of measuring how long it runs.
function wait_for_block_number_nodes()
{
    local expected=$1
    local what=$2

    for _ in $(seq 1 600)
    do
        if [[ "$(block_number_nodes)" == "$expected" ]]; then
            return 0
        fi
        sleep 0.1
    done

    fail "Did not observe $what: expected $expected block number nodes under $ZK_TABLE/block_numbers/all, found $(block_number_nodes)"
}

function lock_nodes()
{
    $CLICKHOUSE_CLIENT --query "
        SELECT count() FROM system.zookeeper
        WHERE path = '$ZK_TABLE/lightweight_updates' AND name = 'lock'"
}

function setup_table()
{
    $CLICKHOUSE_CLIENT --query "
        SET insert_keeper_fault_injection_probability = 0.0;
        DROP TABLE IF EXISTS $TABLE SYNC;

        CREATE TABLE $TABLE (id UInt64, s String)
        ENGINE = ReplicatedMergeTree('/zookeeper/{database}/$TABLE/', '1')
        ORDER BY id
        SETTINGS
            enable_block_number_column = 1,
            enable_block_offset_column = 1;

        INSERT INTO $TABLE VALUES (1, 'aa'), (5, 'bb');
    " || fail "Failed to create and fill $TABLE"
}

# Starts an insert that parks before the commit `multi` with its block number already allocated, so it
# is a committing operation the update must wait for, for as long as the test needs.
function park_insert()
{
    INSERT_QID="${CLICKHOUSE_TEST_UNIQUE_NAME}_insert"
    local insert_err="$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}_insert.err"

    $CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT $FP" || fail "Cannot enable $FP"

    # Everything below reads the armed and paused state as evidence, so an unarmed run would be vacuous.
    if [[ "$($CLICKHOUSE_CLIENT --query "SELECT enabled FROM system.fail_points WHERE name = '$FP'")" != 1 ]]; then
        fail "Failpoint $FP is not enabled"
    fi

    $CLICKHOUSE_CLIENT --query_id "$INSERT_QID" --query "
        INSERT INTO $TABLE SELECT number + 100, 'ins' FROM numbers(2)
        SETTINGS insert_keeper_fault_injection_probability = 0, async_insert = 0;
    " >/dev/null 2>"$insert_err" &
    INSERT_PID=$!

    if ! timeout "$WAIT_TIMEOUT_S" $CLICKHOUSE_CLIENT --query "SYSTEM WAIT FAILPOINT $FP PAUSE"; then
        fail "The insert did not reach $FP"
    fi

    # The failpoint is one-shot, so it is consumed by the pause it just reported.
    if [[ "$($CLICKHOUSE_CLIENT --query "SELECT enabled FROM system.fail_points WHERE name = '$FP'")" != 0 ]]; then
        fail "The insert did not consume $FP"
    fi

    wait_for_block_number_nodes 1 "the parked insert holds its block number"
}

# Starts a lightweight update with `update_sequential_consistency` and blocks until it holds a block
# number of the parked insert's partition, i.e. until it is inside the wait.
function start_update()
{
    local arm=$1
    local overflow_mode=$2
    local max_execution_time=$3

    UPDATE_QID="${CLICKHOUSE_TEST_UNIQUE_NAME}_update_$arm"
    local update_err="$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}_update_$arm.err"

    $CLICKHOUSE_CLIENT --query_id "$UPDATE_QID" --query "
        UPDATE $TABLE SET s = 'upd' WHERE id = 1
        SETTINGS enable_lightweight_update = 1, update_sequential_consistency = 1,
                 update_parallel_mode = 'sync', max_execution_time = $max_execution_time,
                 timeout_overflow_mode = '$overflow_mode';
    " >/dev/null 2>"$update_err" &
    UPDATE_PID=$!

    wait_for_block_number_nodes 2 "the update reached the wait for committing operations"

    if [[ "$(lock_nodes)" != 1 ]]; then
        fail "The waiting update does not hold its lightweight update lock"
    fi
}

# Waits for the victim to exit and checks that it died of its own cancellation. Must be called while
# the insert is still parked, so the exit cannot be explained by the insert finishing.
function wait_for_update_death()
{
    local arm=$1
    local update_err="$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}_update_$arm.err"
    local died=0

    for _ in $(seq 1 600)
    do
        if ! kill -0 "$UPDATE_PID" 2>/dev/null; then
            died=1
            break
        fi
        sleep 0.1
    done

    [[ "$died" == 1 ]] || fail "The update did not die within ${WAIT_TIMEOUT_S} s while the insert was parked"

    local rc=0
    wait "$UPDATE_PID" 2>/dev/null || rc=$?
    UPDATE_PID=

    [[ "$rc" != 0 ]] || fail "The update succeeded instead of dying"

    if [[ "$arm" == kill ]]; then
        # Only a cancellation report proves the kill was noticed rather than the wait ending by itself.
        if ! grep -qF "QUERY_WAS_CANCELLED" "$update_err"; then
            echo "The killed update did not report QUERY_WAS_CANCELLED:" >&2
            cat "$update_err" >&2
            fail "Unexpected update error"
        fi
    else
        # The query's own limit, not the trailing `Failed to sync replica with timeout` of another wait.
        if ! grep -qF "Timeout exceeded:" "$update_err" || ! grep -qF "maximum:" "$update_err"; then
            echo "The timed-out update did not report its own $arm timeout:" >&2
            cat "$update_err" >&2
            fail "Unexpected update error"
        fi
    fi
}

function assert_insert_still_parked()
{
    kill -0 "$INSERT_PID" 2>/dev/null || fail "The parked insert finished before the update died, so this arm proves nothing"
}

# A cancelled update must not keep the table blocked: its block number and its lightweight update
# lock are ephemeral nodes released by the update holder on the exception path.
function assert_keeper_nodes_released()
{
    wait_for_block_number_nodes 1 "the update released its block number"

    for _ in $(seq 1 600)
    do
        if [[ "$(lock_nodes)" == 0 ]]; then
            return 0
        fi
        sleep 0.1
    done

    fail "The update left its lightweight update lock in Keeper"
}

function release_insert()
{
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT $FP" || fail "Cannot disable $FP"

    local rc=0
    wait "$INSERT_PID" 2>/dev/null || rc=$?
    INSERT_PID=
    [[ "$rc" == 0 ]] || fail "The released insert failed"

    wait_for_block_number_nodes 0 "the released insert removed its block number"

    local rows
    rows=$($CLICKHOUSE_CLIENT --query "SELECT count() FROM $TABLE")
    [[ "$rows" == 4 ]] || fail "Expected 4 rows after the released insert, found $rows"
}

function run_arm()
{
    local arm=$1
    local overflow_mode=$2
    local max_execution_time=$3

    setup_table
    park_insert
    start_update "$arm" "$overflow_mode" "$max_execution_time"

    if [[ "$arm" == kill ]]; then
        local kill_out
        kill_out=$(timeout "$WAIT_TIMEOUT_S" $CLICKHOUSE_CLIENT --query "KILL QUERY WHERE query_id = '$UPDATE_QID' ASYNC") \
            || fail "KILL QUERY did not return while the update was waiting"
        # An empty result means nothing was killed, so the arm would pass without exercising anything.
        [[ -n "$kill_out" ]] || fail "KILL QUERY matched no query"
    fi

    wait_for_update_death "$arm"
    assert_insert_still_parked
    assert_keeper_nodes_released
    release_insert

    $CLICKHOUSE_CLIENT --query "DROP TABLE $TABLE SYNC" || fail "Cannot drop $TABLE"
}

run_arm kill throw 0
run_arm throw throw 5
run_arm break break 5

$CLICKHOUSE_CLIENT --query "SELECT 'ok'"
