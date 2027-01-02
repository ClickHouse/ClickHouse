#!/usr/bin/env bash
# Tags: zookeeper, no-parallel, no-fasttest, no-shared-merge-tree, no-replicated-database
# Tag no-parallel: the `rmt_lightweight_update_pause_after_block_allocation` failpoint is server-global.
# Tag no-fasttest: a test that arms a fail point runs alone, which is expensive in the fast test.
# Tag no-shared-merge-tree: checks the wait for block number locks of `ReplicatedMergeTree`.
# Tag no-replicated-database: the other replica runs the replicated TRUNCATE on its own.

# `TRUNCATE` waits for the block number locks of a concurrent lightweight update to disappear.
# That wait must observe max_execution_time and KILL QUERY instead of waiting for the update or lock_acquire_timeout.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT --query "
    DROP TABLE IF EXISTS t_cancel_wait SYNC;
    CREATE TABLE t_cancel_wait (p UInt8, k UInt64, v UInt64)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_cancel_wait', 'r1')
    PARTITION BY p ORDER BY k
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
    INSERT INTO t_cancel_wait SELECT number % 2, number, 0 FROM numbers(100);
"

$CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT rmt_lightweight_update_pause_after_block_allocation"

$CLICKHOUSE_CLIENT --query "
    UPDATE t_cancel_wait SET v = v + 1 WHERE 1
    SETTINGS enable_lightweight_update = 1, update_sequential_consistency = 0;
" &
update_pid=$!

if ! timeout 60 $CLICKHOUSE_CLIENT --query "SYSTEM WAIT FAILPOINT rmt_lightweight_update_pause_after_block_allocation PAUSE"
then
    echo "The update did not pause after allocating its block numbers" >&2
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT rmt_lightweight_update_pause_after_block_allocation"
    exit 2
fi

# The update now holds its block number locks in both partitions. lock_acquire_timeout is far above the test time.
$CLICKHOUSE_CLIENT --query "TRUNCATE TABLE t_cancel_wait SETTINGS max_execution_time = 1, lock_acquire_timeout = 1000" 2>&1 \
    | grep -o -m1 "TIMEOUT_EXCEEDED"

query_id="${CLICKHOUSE_DATABASE}_truncate_to_kill"
$CLICKHOUSE_CLIENT --query_id "$query_id" --query "TRUNCATE TABLE t_cancel_wait SETTINGS lock_acquire_timeout = 1000" > "${CLICKHOUSE_TMP}/truncate_to_kill.log" 2>&1 &
truncate_pid=$!

for _ in {1..600}
do
    [ "$($CLICKHOUSE_CLIENT --query "SELECT count() FROM system.processes WHERE query_id = '$query_id'")" = 1 ] && break
    sleep 0.1
done

$CLICKHOUSE_CLIENT --query "KILL QUERY WHERE query_id = '$query_id' SYNC FORMAT Null"
wait "$truncate_pid"
grep -o -m1 "QUERY_WAS_CANCELLED" "${CLICKHOUSE_TMP}/truncate_to_kill.log"

# Both truncates stopped before dropping anything.
$CLICKHOUSE_CLIENT --query "SELECT count() FROM t_cancel_wait"

$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT rmt_lightweight_update_pause_after_block_allocation"
wait "$update_pid"

$CLICKHOUSE_CLIENT --query "SELECT count(), sum(v) FROM t_cancel_wait SETTINGS apply_patch_parts = 1"
$CLICKHOUSE_CLIENT --query "DROP TABLE t_cancel_wait SYNC"
