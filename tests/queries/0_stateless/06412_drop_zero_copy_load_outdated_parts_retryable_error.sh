#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, no-replicated-database, no-shared-merge-tree, no-random-detach
# Tag no-fasttest: failpoints and Keeper (as 05227_load_outdated_parts_retryable_error)
# Tag no-parallel: SYSTEM ENABLE FAILPOINT is process-wide and makes the outdated-parts loading of every table fail
# Tag no-replicated-database: an explicit ReplicatedMergeTree path and replica name
# Tag no-shared-merge-tree: SharedMergeTree supports no zero-copy replication
# Tag no-random-detach: a re-attach while the fail point is enabled fails to load the table, so the `DROP TABLE` does
# not find it

# DROP of a zero-copy table loads its remaining outdated parts synchronously. A retryable error there must fail
# the drop, which is retried later, and must not terminate the server.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT merge_tree_load_outdated_parts_retryable_error"' EXIT

$CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability=0 -q "
    DROP TABLE IF EXISTS t_drop_zero_copy SYNC;
    CREATE TABLE t_drop_zero_copy (x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_drop_zero_copy', 'r1') ORDER BY x
        SETTINGS disk = 'local_disk_2', allow_remote_fs_zero_copy_replication = 1, old_parts_lifetime = 600;
    INSERT INTO t_drop_zero_copy VALUES (1);
    INSERT INTO t_drop_zero_copy VALUES (2);
    OPTIMIZE TABLE t_drop_zero_copy FINAL;
    SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 't_drop_zero_copy' AND NOT active;
"

# The background loading of the outdated parts after ATTACH fails and leaves both parts unloaded.
$CLICKHOUSE_CLIENT -q "
    DETACH TABLE t_drop_zero_copy;
    SYSTEM ENABLE FAILPOINT merge_tree_load_outdated_parts_retryable_error;
    ATTACH TABLE t_drop_zero_copy;
"

uuid=$($CLICKHOUSE_CLIENT -q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 't_drop_zero_copy'")

$CLICKHOUSE_CLIENT -q "DROP TABLE t_drop_zero_copy SYNC" &
drop_pid=$!

failed=0
deadline=$((SECONDS + 60))
while (( SECONDS < deadline )); do
    $CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS text_log"
    failed=$($CLICKHOUSE_CLIENT -q "
        SELECT count() > 0 FROM system.text_log
        WHERE event_time >= now() - INTERVAL 10 MINUTE AND logger_name = 'DatabaseCatalog'
            AND message LIKE '%Cannot drop table%$uuid%Will retry later%'
            AND message LIKE '%Injected retryable error while loading outdated part%'")
    [ "$failed" = "1" ] && break
    sleep 0.5
done
[ "$failed" = "1" ] && echo "drop failed with the retryable error" || echo "drop did not fail: $failed"

$CLICKHOUSE_CLIENT -q "SELECT 1"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.dropped_tables WHERE uuid = '$uuid'"

$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT merge_tree_load_outdated_parts_retryable_error"
wait $drop_pid
echo "drop exit code $?"

$CLICKHOUSE_CLIENT -q "EXISTS TABLE t_drop_zero_copy"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.dropped_tables WHERE uuid = '$uuid'"
