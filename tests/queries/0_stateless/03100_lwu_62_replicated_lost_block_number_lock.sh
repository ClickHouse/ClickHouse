#!/usr/bin/env bash
# Tags: long, zookeeper, no-fasttest, no-replicated-database, no-shared-merge-tree, no-parallel, no-simple-replicated-merge-tree
# no-simple-replicated-merge-tree: the engine does not support lightweight updates.
# long: the stalled update waits 45 s, longer than the 30 s Keeper session timeout.
# no-replicated-database, no-shared-merge-tree: the test reads the block_numbers path of the table in Keeper.
# no-parallel: SYSTEM RECONNECT ZOOKEEPER ends the Keeper session of the whole server.

# A lightweight update whose Keeper session ends before it takes its snapshot loses the lock of its block number,
# so the patches around that block number can be merged. The update must then fail with ABORTED, not LOGICAL_ERROR.

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -m -q "
DROP TABLE IF EXISTS t_lwu_lost_lock SYNC;
CREATE TABLE t_lwu_lost_lock (id UInt64, c1 UInt64)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_lwu_lost_lock', '1')
ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, remove_unused_patch_parts = 0, max_bytes_to_merge_at_max_space_in_pool = 1;
INSERT INTO t_lwu_lost_lock SELECT number, number FROM numbers(10);
UPDATE t_lwu_lost_lock SET c1 = 100 WHERE id = 1 SETTINGS enable_lightweight_update = 1;
"

block_numbers_path="/clickhouse/tables/${CLICKHOUSE_DATABASE}/t_lwu_lost_lock/block_numbers/all"
update_output="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_update.out"
stalled_update_query_id="${CLICKHOUSE_DATABASE}_stalled_update"

# Allocates its block number, then stalls before taking its snapshot.
$CLICKHOUSE_CLIENT --query_id="$stalled_update_query_id" -q "
UPDATE t_lwu_lost_lock SET c1 = 200 WHERE id = 2
SETTINGS enable_lightweight_update = 1, merge_tree_storage_snapshot_sleep_ms = 45000" > "$update_output" 2>&1 &
update_pid=$!

for _ in {1..100}; do
    [[ $($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.zookeeper WHERE path = '$block_numbers_path'") -gt 0 ]] && break
    sleep 0.1
done

# Reconnect only once the update sleeps before its snapshot, so that it cannot fail before it.
for _ in {1..300}; do
    $CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS text_log"
    [[ $($CLICKHOUSE_CLIENT -q "
        SELECT count() FROM system.text_log
        WHERE event_date >= yesterday() AND event_time >= now() - 600
            AND query_id = '$stalled_update_query_id'
            AND message_format_string = 'Injecting {}ms artificial delay before taking storage snapshot'
        SETTINGS max_rows_to_read = 0") -gt 0 ]] && break
    sleep 0.1
done

$CLICKHOUSE_CLIENT -q "SYSTEM RECONNECT ZOOKEEPER"

# The lock may live until the session timeout if the old session is not closed explicitly.
for _ in {1..400}; do
    [[ $($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.zookeeper WHERE path = '$block_numbers_path'" 2>/dev/null) == 0 ]] && break
    sleep 0.1
done

# The table is read-only for a moment after the reconnect.
for _ in {1..100}; do
    $CLICKHOUSE_CLIENT -q "UPDATE t_lwu_lost_lock SET c1 = 300 WHERE id = 3 SETTINGS enable_lightweight_update = 1" 2>/dev/null && break
    sleep 0.1
done

patch_partition=$($CLICKHOUSE_CLIENT -q "SELECT DISTINCT partition_id FROM system.parts WHERE database = currentDatabase() AND table = 't_lwu_lost_lock' AND active AND startsWith(name, 'patch')")
$CLICKHOUSE_CLIENT -q "OPTIMIZE TABLE t_lwu_lost_lock PARTITION ID '$patch_partition' FINAL"

# The merged patch part spans the block number of the stalled update.
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 't_lwu_lost_lock' AND active AND startsWith(name, 'patch')"

wait $update_pid
grep -c LOGICAL_ERROR "$update_output"
grep -q 'is not locked anymore.*(ABORTED)' "$update_output" && echo 1 || echo 0

$CLICKHOUSE_CLIENT -q "SELECT id, c1 FROM t_lwu_lost_lock WHERE id IN (1, 2, 3) ORDER BY id"

rm -f "$update_output"
$CLICKHOUSE_CLIENT -q "DROP TABLE t_lwu_lost_lock SYNC"
