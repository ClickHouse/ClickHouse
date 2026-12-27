#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-ordinary-database, no-replicated-database, no-shared-merge-tree
# no-parallel: both transaction failpoints are server-wide.
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# shellcheck source=./transactions.lib
. "$CUR_DIR"/transactions.lib
set -e

cleanup() {
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT transaction_force_unknown_state_before_commit" 2>/dev/null || true
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT transaction_rollback_pause_after_mark" 2>/dev/null || true
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS rollback_completion;
    CREATE TABLE rollback_completion (k UInt64) ENGINE = MergeTree ORDER BY tuple();
    SYSTEM STOP MERGES rollback_completion;
    INSERT INTO rollback_completion VALUES (1);
    INSERT INTO rollback_completion VALUES (2);"

tx 1 "BEGIN TRANSACTION"
tx 1 "SET throw_on_unsupported_query_inside_transaction = 0"
tx 1 "ALTER TABLE rollback_completion DROP PARTITION ID 'all'"

# A lost reply without a CSN entry makes the transaction log thread roll back the changes.
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT transaction_rollback_pause_after_mark"
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT transaction_force_unknown_state_before_commit"
log="$CLICKHOUSE_TMP/$CLICKHOUSE_TEST_UNIQUE_NAME.log"
tx 1 "COMMIT" >"$log" &
writer=$!

$CLICKHOUSE_CLIENT --max_execution_time 60 -q "SYSTEM WAIT FAILPOINT transaction_rollback_pause_after_mark PAUSE"
$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT transaction_force_unknown_state_before_commit"
# The same waiter protects the partition guard of a UNIQUE KEY write. The rollback
# is claimed, but the original parts have not yet been restored.
$CLICKHOUSE_CLIENT -q "
    SELECT count() FROM system.processes
    WHERE current_database = currentDatabase() AND query = 'COMMIT'"
$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT transaction_rollback_pause_after_mark"
wait "$writer"
if ! grep -q 'was rolled back' "$log"; then
    cat "$log" >&2
    exit 1
fi
# Clear the failed transaction from the HTTP session before reusing it.
tx 1 "ROLLBACK"
$CLICKHOUSE_CLIENT -q "SELECT k FROM rollback_completion ORDER BY k; DROP TABLE rollback_completion;"
