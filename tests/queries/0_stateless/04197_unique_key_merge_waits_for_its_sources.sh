#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-ordinary-database, no-replicated-database, no-shared-merge-tree
# UNIQUE KEY: a merge that takes a part whose INSERT has not reached its commit point waits for that
# commit, then merges.
#   1. OPTIMIZE: red if it fails with SERIALIZATION_ERROR instead of waiting.
#   2. DRY RUN: red if it merges at once and finds the replaced key twice.
# no-parallel: `unique_key_insert_pause_before_commit` is server-wide.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

set -e

CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --enable_unique_key 1"

cleanup() {
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT unique_key_insert_pause_before_commit" 2>/dev/null || true
}
trap cleanup EXIT

# Returns once the server has logged a message starting with `$2` since time `$1`. Not keyed by
# query_id: OPTIMIZE runs its merge under the merge's own query_id.
wait_for_log() {
    for _ in {1..240}; do
        logged=$($CLICKHOUSE_CLIENT --query "
            SYSTEM FLUSH LOGS text_log;
            SELECT count() FROM system.text_log
            WHERE event_date >= yesterday() AND event_time_microseconds >= '$1' AND startsWith(message, '$2')")
        [[ "$logged" -gt 0 ]] && return
        sleep 0.5
    done
    echo "never logged '$2'"
    exit 1
}

# Runs merge statement `$1` while the INSERT of the part it takes is paused before its commit.
merge_waits_for_insert() {
    $CLICKHOUSE_CLIENT --query "DROP TABLE IF EXISTS uk_merge_sources"
    $CLICKHOUSE_CLIENT --query "
        CREATE TABLE uk_merge_sources (id UInt64, v String)
        ENGINE = MergeTree ORDER BY id UNIQUE KEY (id) SETTINGS merge_selector_algorithm = 'Manual'"
    $CLICKHOUSE_CLIENT --query "INSERT INTO uk_merge_sources SELECT number, 'a' FROM numbers(3)"

    # The INSERT's part is active, and the INSERT holds its partition, until the pause is released.
    $CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT unique_key_insert_pause_before_commit"
    $CLICKHOUSE_CLIENT --async_insert 0 --query "INSERT INTO uk_merge_sources SELECT 1, 'b'" &
    insert_pid=$!
    $CLICKHOUSE_CLIENT --max_execution_time 120 --query "
        SYSTEM WAIT FAILPOINT unique_key_insert_pause_before_commit PAUSE"

    since=$($CLICKHOUSE_CLIENT --query "SELECT now64(6)")
    merge_id="${CLICKHOUSE_DATABASE}_merge"
    merge_stderr="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_merge.stderr"
    $CLICKHOUSE_CLIENT --query_id "$merge_id" --query "$1" 2>"$merge_stderr" &
    merge_pid=$!
    wait_for_log "$since" "UNIQUE KEY: part all_2_2_0 waits for tid"
    $CLICKHOUSE_CLIENT --query "SELECT 'merge_waiting', count() FROM system.processes WHERE query_id = '$merge_id'"

    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT unique_key_insert_pause_before_commit"
    wait "$insert_pid" && echo "insert_committed 1" || echo "insert_committed 0"
    wait "$merge_pid" && echo "merge_ok 1" || { echo "merge_ok 0"; cat "$merge_stderr"; }

    $CLICKHOUSE_CLIENT --query "
        SELECT 'parts', count(), sum(rows) FROM system.parts
        WHERE database = currentDatabase() AND table = 'uk_merge_sources' AND active"
    $CLICKHOUSE_CLIENT --query "SELECT id, v FROM uk_merge_sources ORDER BY id"
    $CLICKHOUSE_CLIENT --query "DROP TABLE uk_merge_sources"
}

for statement in \
    "OPTIMIZE TABLE uk_merge_sources FINAL" \
    "OPTIMIZE TABLE uk_merge_sources DRY RUN PARTS 'all_1_1_0', 'all_2_2_0'"
do
    echo "$statement"
    merge_waits_for_insert "$statement"
done
