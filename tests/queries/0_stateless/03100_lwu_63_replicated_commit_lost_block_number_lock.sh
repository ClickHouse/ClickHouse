#!/usr/bin/env bash
# Tags: long, zookeeper, no-fasttest, no-replicated-database, no-shared-merge-tree, no-parallel, no-simple-replicated-merge-tree
# no-simple-replicated-merge-tree: the engine does not support lightweight updates.
# long: the stalled update sleeps 45 s, longer than the 30 s expiry of a Keeper session whose close was not sent.
# no-replicated-database, no-shared-merge-tree: the test reads the block_numbers path of the table in Keeper.
# no-parallel: SYSTEM RECONNECT ZOOKEEPER ends the Keeper session of the whole server.

# A lightweight update whose Keeper session ends after its snapshot loses the lock of its block number,
# so a later update does not wait for it. Its commit must then fail instead of silently losing its change.

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -m -q "
DROP TABLE IF EXISTS t_lwu_commit_lost_lock SYNC;
CREATE TABLE t_lwu_commit_lost_lock (id UInt64, c1 UInt64)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_lwu_commit_lost_lock', '1')
ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, remove_unused_patch_parts = 0, max_bytes_to_merge_at_max_space_in_pool = 1;
INSERT INTO t_lwu_commit_lost_lock SELECT number, number FROM numbers(10);
UPDATE t_lwu_commit_lost_lock SET c1 = 100 WHERE id = 1 SETTINGS enable_lightweight_update = 1, insert_keeper_fault_injection_probability = 0;
"

block_numbers_path="/clickhouse/tables/${CLICKHOUSE_DATABASE}/t_lwu_commit_lost_lock/block_numbers/all"
update_output="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_update.out"
stalled_update_query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_stalled"

# Sleeps after it has taken its snapshot and started reading.
$CLICKHOUSE_CLIENT --query_id="$stalled_update_query_id" -q "
UPDATE t_lwu_commit_lost_lock SET c1 = c1 + 1 + sleep(45) WHERE id = 1
SETTINGS enable_lightweight_update = 1, allow_nondeterministic_mutations = 1,
    function_sleep_max_microseconds_per_block = 60000000, insert_keeper_fault_injection_probability = 0" > "$update_output" 2>&1 &
update_pid=$!

for _ in {1..300}; do
    [[ $($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.processes WHERE query_id = '$stalled_update_query_id' AND read_rows > 0") == 1 ]] && break
    sleep 0.1
done

$CLICKHOUSE_CLIENT -q "SYSTEM RECONNECT ZOOKEEPER"

# The lock may live until the session timeout if the old session is not closed explicitly.
for _ in {1..400}; do
    [[ $($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.zookeeper WHERE path = '$block_numbers_path'" 2>/dev/null) == 0 ]] && break
    sleep 0.1
done

# The table keeps the closed session until it notices, and is then read-only for a moment.
for _ in {1..300}; do
    [[ $($CLICKHOUSE_CLIENT -q "SELECT is_readonly OR is_session_expired FROM system.replicas WHERE database = currentDatabase() AND table = 't_lwu_commit_lost_lock'" 2>/dev/null) == 0 ]] && break
    sleep 0.1
done

$CLICKHOUSE_CLIENT -q "UPDATE t_lwu_commit_lost_lock SET c1 = c1 + 10 WHERE id = 1 SETTINGS enable_lightweight_update = 1, insert_keeper_fault_injection_probability = 0"

patch_partition=$($CLICKHOUSE_CLIENT -q "SELECT DISTINCT partition_id FROM system.parts WHERE database = currentDatabase() AND table = 't_lwu_commit_lost_lock' AND active AND startsWith(name, 'patch')")
$CLICKHOUSE_CLIENT -q "OPTIMIZE TABLE t_lwu_commit_lost_lock PARTITION ID '$patch_partition' FINAL"

wait $update_pid
grep -c 'is not locked anymore: the Keeper session that held the lock expired.*KEEPER_EXCEPTION' "$update_output"

$CLICKHOUSE_CLIENT -q "SELECT c1 FROM t_lwu_commit_lost_lock WHERE id = 1"

rm -f "$update_output"
$CLICKHOUSE_CLIENT -q "DROP TABLE t_lwu_commit_lost_lock SYNC"
