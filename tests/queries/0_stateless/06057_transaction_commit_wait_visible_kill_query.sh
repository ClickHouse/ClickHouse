#!/usr/bin/env bash
# KILL QUERY ends a COMMIT that waits for its changes to become visible; the transaction stays committed,
# and the session can begin a new one.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./transactions.lib
. "$CUR_DIR"/transactions.lib

tx 1 "SET wait_changes_become_visible_after_commit_mode = 'wait_visible', wait_changes_become_visible_timeout_ms = 600000"
tx 1 "BEGIN TRANSACTION"
# The COMMIT of a read-only transaction waits for its snapshot, and no commit reaches this one.
tx 1 "SET TRANSACTION SNAPSHOT 1000000000000"

commit_output="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_commit.out"
tx_async 1 "COMMIT" > "$commit_output" 2>&1

commit_query_ids="query_id LIKE '${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}_tx1_%'"
for _ in {1..600}; do
    [[ $($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.processes WHERE $commit_query_ids") -gt 0 ]] && break
    sleep 0.1
done
$CLICKHOUSE_CLIENT -q "SELECT 'commit_waiting', count() FROM system.processes WHERE $commit_query_ids"

$CLICKHOUSE_CLIENT -q "KILL QUERY WHERE $commit_query_ids ASYNC FORMAT Null"
for _ in {1..300}; do
    [[ $($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.processes WHERE $commit_query_ids") -eq 0 ]] && break
    sleep 0.1
done
$CLICKHOUSE_CLIENT -q "SELECT 'commit_running', count() FROM system.processes WHERE $commit_query_ids"

tx_wait 1
grep -c "Query was cancelled: transaction .* is committed, but its changes may not be visible yet.*QUERY_WAS_CANCELLED" "$commit_output"

# The session can begin a new transaction.
tx 1 "BEGIN TRANSACTION"
tx 1 "ROLLBACK"
