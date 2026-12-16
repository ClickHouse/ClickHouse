#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-ordinary-database, no-replicated-database, no-shared-merge-tree
# UNIQUE KEY: OPTIMIZE selects its parts under a transaction, so it takes only the parts committed at its
# snapshot. An INSERT's part is active from before its commit point.
#   1. OPTIMIZE FINAL beside that part: red if it waits for the INSERT and merges its part
#      (`returned_while_insert_paused` 0) instead of refusing.
#   2. DRY RUN naming that part: red if it waits for the INSERT and merges the part instead of refusing it.
#   3. OPTIMIZE FINAL behind a running merge: red if it does not select again once that merge commits.
# no-parallel: `unique_key_insert_pause_before_commit` and `unique_key_merge_pause_before_commit` are server-wide.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --enable_unique_key 1"

cleanup() {
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT unique_key_insert_pause_before_commit" 2>/dev/null || true
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT unique_key_merge_pause_before_commit" 2>/dev/null || true
}
trap cleanup EXIT

create_table() {
    $CLICKHOUSE_CLIENT --query "DROP TABLE IF EXISTS uk_optimize"
    $CLICKHOUSE_CLIENT --query "
        CREATE TABLE uk_optimize (id UInt64, v String)
        ENGINE = MergeTree ORDER BY id UNIQUE KEY (id) SETTINGS merge_selector_algorithm = 'Manual'"
    $CLICKHOUSE_CLIENT --query "INSERT INTO uk_optimize SELECT number, 'a' FROM numbers(3)"
}

print_table() {
    $CLICKHOUSE_CLIENT --query "
        SELECT 'parts', count(), sum(rows) FROM system.parts
        WHERE database = currentDatabase() AND table = 'uk_optimize' AND active"
    $CLICKHOUSE_CLIENT --query "SELECT id, v FROM uk_optimize ORDER BY id"
}

# Returns 0 once process `$1` has exited, 1 if it still runs after 60 seconds.
wait_for_exit() {
    for _ in {1..120}; do
        kill -0 "$1" 2>/dev/null || return 0
        sleep 0.5
    done
    return 1
}

# Runs statement `$1` while the INSERT of part all_2_2_0 is paused between its publish and its commit,
# then prints the first match of `$2` in its error.
merge_beside_paused_insert() {
    create_table
    $CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT unique_key_insert_pause_before_commit"
    $CLICKHOUSE_CLIENT --async_insert 0 --query "INSERT INTO uk_optimize SELECT 1, 'b'" &
    insert_pid=$!
    $CLICKHOUSE_CLIENT --max_execution_time 120 --query "
        SYSTEM WAIT FAILPOINT unique_key_insert_pause_before_commit PAUSE"

    merge_stderr="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_merge.stderr"
    $CLICKHOUSE_CLIENT --query "$1" 2>"$merge_stderr" &
    merge_pid=$!
    if wait_for_exit "$merge_pid" && kill -0 "$insert_pid" 2>/dev/null; then
        echo "returned_while_insert_paused 1"
    else
        echo "returned_while_insert_paused 0"
    fi

    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT unique_key_insert_pause_before_commit"
    wait "$insert_pid" && echo "insert_committed 1" || echo "insert_committed 0"
    wait "$merge_pid" && echo "merge_ok 1" || echo "merge_ok 0"
    grep -o -m1 "$2" "$merge_stderr" || echo "no '$2'"

    print_table
}

echo "1. OPTIMIZE FINAL"
merge_beside_paused_insert "OPTIMIZE TABLE uk_optimize FINAL SETTINGS optimize_throw_if_noop = 1" \
    "Part all_2_2_0 is not visible in transaction"

echo "2. DRY RUN"
merge_beside_paused_insert "OPTIMIZE TABLE uk_optimize DRY RUN PARTS 'all_1_1_0', 'all_2_2_0'" "NO_SUCH_DATA_PART"

echo "3. OPTIMIZE FINAL behind a running merge"
create_table
$CLICKHOUSE_CLIENT --query "INSERT INTO uk_optimize SELECT 1, 'b'"
$CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT unique_key_merge_pause_before_commit"
$CLICKHOUSE_CLIENT --query "SYSTEM SCHEDULE MERGE uk_optimize PARTS 'all_1_1_0', 'all_2_2_0'"
$CLICKHOUSE_CLIENT --max_execution_time 120 --query "SYSTEM WAIT FAILPOINT unique_key_merge_pause_before_commit PAUSE"
$CLICKHOUSE_CLIENT --query "INSERT INTO uk_optimize SELECT 3, 'c'"

optimize_id="${CLICKHOUSE_DATABASE}_optimize_final"
$CLICKHOUSE_CLIENT --query_id "$optimize_id" --optimize_throw_if_noop 1 --query "OPTIMIZE TABLE uk_optimize FINAL" &
optimize_pid=$!
optimize_waited=0
for _ in {1..240}; do
    logged=$($CLICKHOUSE_CLIENT --query "
        SYSTEM FLUSH LOGS text_log;
        SELECT count() FROM system.text_log
        WHERE event_date >= yesterday() AND event_time >= now() - 600 AND query_id = '$optimize_id'
            AND startsWith(message, 'Waiting for currently running merges')")
    if [[ "$logged" -gt 0 ]]; then
        optimize_waited=1
        break
    fi
    sleep 0.5
done
echo "optimize_waited $optimize_waited"

$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT unique_key_merge_pause_before_commit"
wait "$optimize_pid" && echo "optimize_ok 1" || echo "optimize_ok 0"
print_table

$CLICKHOUSE_CLIENT --query "DROP TABLE uk_optimize"
