#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-ordinary-database, no-replicated-database, no-shared-merge-tree
# UNIQUE KEY: an INSERT of an existing key while `KILL TRANSACTION` rolls back a merge waits for the rollback, then
# replaces the row: red if the INSERT is refused, or if the key is returned twice.
# no-parallel: the failpoints are server-wide.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --enable_unique_key 1"
COMMIT_FP=transaction_commit_pause_before_csn_cas
ROLLBACK_FP=transaction_rollback_pause_after_mark

cleanup() {
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT $COMMIT_FP" 2>/dev/null || true
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT $ROLLBACK_FP" 2>/dev/null || true
}
trap cleanup EXIT

# Returns once command `$2...` prints `$1`.
wait_for_output() {
    for _ in {1..240}; do
        "${@:2}" 2>/dev/null | grep -q "$1" && return
        sleep 0.5
    done
    echo "never got '$1' from: ${*:2}"
    exit 1
}

$CLICKHOUSE_CLIENT --query "DROP TABLE IF EXISTS uk_rollback"
$CLICKHOUSE_CLIENT --query "
    CREATE TABLE uk_rollback (id UInt64, v String)
    ENGINE = MergeTree ORDER BY id UNIQUE KEY (id) SETTINGS merge_selector_algorithm = 'Manual'"
$CLICKHOUSE_CLIENT --query "INSERT INTO uk_rollback SELECT number, 'old' FROM numbers(2)"
$CLICKHOUSE_CLIENT --query "INSERT INTO uk_rollback SELECT number, 'old' FROM numbers(2, 2)"

# The merge replaces its sources, then stops before it commits.
# Not SYSTEM WAIT FAILPOINT, here and for the rollback: transactions of background tasks pause at both failpoints too.
$CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT $COMMIT_FP"
timeout 120 $CLICKHOUSE_CLIENT --query "OPTIMIZE TABLE uk_rollback FINAL" >/dev/null 2>&1 &
merge_pid=$!
wait_for_output all_1_2_1 $CLICKHOUSE_CLIENT --query "
    SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'uk_rollback'"
merge_tid=$($CLICKHOUSE_CLIENT --query "
    SELECT creation_tid FROM system.parts
    WHERE database = currentDatabase() AND table = 'uk_rollback' AND name = 'all_1_2_1'")

$CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT $ROLLBACK_FP"
timeout 120 $CLICKHOUSE_CLIENT --query "KILL TRANSACTION WHERE tid = $merge_tid FORMAT Null" &
kill_pid=$!
wait_for_output ROLLED_BACK $CLICKHOUSE_CLIENT --query "SELECT state FROM system.transactions WHERE tid = $merge_tid"
$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT $COMMIT_FP"

# Synchronous and INSERT SELECT, so its server logs come back here while it runs.
insert_log="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_insert.log"
timeout 120 $CLICKHOUSE_CLIENT --async_insert 0 --send_logs_level trace --query "INSERT INTO uk_rollback SELECT 1, 'new'" \
    2>"$insert_log" &
insert_pid=$!
wait_for_output "waiting for the partition guard" cat "$insert_log"
# Time for an INSERT that does not wait to be refused.
sleep 1

$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT $ROLLBACK_FP"
wait "$kill_pid"
wait "$merge_pid" && echo "merge committed" || echo "merge failed"
wait "$insert_pid" && echo "insert succeeded" || echo "insert failed"
$CLICKHOUSE_CLIENT --query "SELECT id, v FROM uk_rollback ORDER BY id, v"

$CLICKHOUSE_CLIENT --query "DROP TABLE uk_rollback"
rm "$insert_log"
