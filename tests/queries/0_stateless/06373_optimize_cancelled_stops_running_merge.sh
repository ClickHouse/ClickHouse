#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest, no-shared-merge-tree
# - no-parallel: the test waits on the server-global failpoint `merge_task_projection_stage_pause`, which pauses the projection merges of every table.
# - no-fasttest: failpoints are not available in the fast test build.
# - no-shared-merge-tree: checks the merge that `OPTIMIZE` of a `MergeTree` runs itself.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT merge_task_projection_stage_pause"
    rm -f "${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"_*.out
}
trap cleanup EXIT

# Runs OPTIMIZE FINAL of a new table $1 with query id $2 and extra settings $3, cancels it while its only merge is
# running (with KILL QUERY if $4 = kill, else by its max_execution_time), then lets the merge continue.
function run_case()
{
    local table="$1" query_id="$2" settings="$3" kill="$4"
    local out="${CLICKHOUSE_TMP}/${query_id}.out"

    # One partition: OPTIMIZE FINAL runs one merge on the query thread. The projection makes the merge stop at
    # the failpoint. `max_bytes_to_merge_at_max_space_in_pool = 1` keeps background merges away from these parts;
    # OPTIMIZE FINAL merges them regardless of size.
    $CLICKHOUSE_CLIENT -q "
        CREATE TABLE $table (k UInt64, PROJECTION agg (SELECT k, count() GROUP BY k))
        ENGINE = MergeTree ORDER BY k
        SETTINGS max_bytes_to_merge_at_max_space_in_pool = 1;
        INSERT INTO $table SELECT number FROM numbers(100);
        INSERT INTO $table SELECT number FROM numbers(100);
        SYSTEM ENABLE FAILPOINT merge_task_projection_stage_pause;
    "

    $CLICKHOUSE_CLIENT --query_id "$query_id" -q "OPTIMIZE TABLE $table FINAL $settings" > "$out" 2>&1 &
    local client_pid=$!

    if [[ "$kill" == kill ]]; then
        # The merge is running, past its horizontal stage.
        $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT merge_task_projection_stage_pause PAUSE"
        $CLICKHOUSE_CLIENT -q "KILL QUERY WHERE query_id = '$query_id' ASYNC FORMAT Null"
    else
        # Not waiting on the failpoint: a merge that stops on the timeout before the pause never reaches it.
        while clickhouse_test_time_left && kill -0 "$client_pid" 2>/dev/null; do
            [[ $($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.merges WHERE database = currentDatabase() AND table = '$table'") -gt 0 ]] && break
            sleep 0.1
        done
    fi
    while clickhouse_test_time_left && kill -0 "$client_pid" 2>/dev/null; do
        [[ $($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.processes WHERE query_id = '$query_id' AND is_cancelled") -gt 0 ]] && break
        sleep 0.1
    done
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT merge_task_projection_stage_pause"
    wait "$client_pid"

    grep -o -m1 'Code: [0-9]*' "$out"
    # The cancelled merge is not committed.
    $CLICKHOUSE_CLIENT -q "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = '$table' AND active"

    # The table is intact and merges.
    $CLICKHOUSE_CLIENT -q "
        OPTIMIZE TABLE $table FINAL;
        SELECT count(), sum(k) FROM $table;
        SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = '$table' AND active;
        DROP TABLE $table;
    "
}

run_case t_kill "${CLICKHOUSE_TEST_UNIQUE_NAME}_kill" "" kill
run_case t_timeout "${CLICKHOUSE_TEST_UNIQUE_NAME}_timeout" "SETTINGS max_execution_time = 3" ""
