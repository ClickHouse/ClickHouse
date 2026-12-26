#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-ordinary-database, no-replicated-database, no-shared-merge-tree
# The failpoint pauses all UNIQUE KEY merges and mutations on the server.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e
CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --enable_unique_key 1"

cleanup() {
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT unique_key_merge_pause_before_commit" || true
    $CLICKHOUSE_CLIENT --query "DROP TABLE IF EXISTS uk_cancel SYNC"
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT --query "
    DROP TABLE IF EXISTS uk_cancel SYNC;
    CREATE TABLE uk_cancel (id UInt64, value UInt64) ENGINE = MergeTree ORDER BY id UNIQUE KEY (id);
    INSERT INTO uk_cancel SELECT number, number FROM numbers(10);"

# Kill the mutation after the pipeline finishes, before its implicit transaction commits.
$CLICKHOUSE_CLIENT --max_execution_time 120 --query "
    SYSTEM ENABLE FAILPOINT unique_key_merge_pause_before_commit;
    ALTER TABLE uk_cancel UPDATE value = value + 1 WHERE 1 SETTINGS mutations_sync = 0;
    SYSTEM WAIT FAILPOINT unique_key_merge_pause_before_commit PAUSE;
    KILL MUTATION WHERE database = currentDatabase() AND table = 'uk_cancel' FORMAT Null;
    SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 'uk_cancel';
    SYSTEM DISABLE FAILPOINT unique_key_merge_pause_before_commit;"

# The mutation entry is gone, but the task can still be running.
for _ in {1..120}; do
    active=$($CLICKHOUSE_CLIENT --query "SELECT count() FROM system.merges WHERE database = currentDatabase() AND table = 'uk_cancel'")
    [[ "$active" == 0 ]] && break
    sleep 0.5
done
[[ "$active" == 0 ]]

$CLICKHOUSE_CLIENT --query "
    SELECT count(), sum(value) FROM uk_cancel;
    ALTER TABLE uk_cancel UPDATE value = value + 10 WHERE 1 SETTINGS mutations_sync = 2;
    SELECT count(), sum(value) FROM uk_cancel;"
