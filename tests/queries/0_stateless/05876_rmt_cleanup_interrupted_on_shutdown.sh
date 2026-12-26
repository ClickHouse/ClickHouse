#!/usr/bin/env bash
# Tags: zookeeper, no-parallel, no-fasttest, no-replicated-database, no-shared-merge-tree
# no-parallel: the failpoint is hit by the cleanup of every ReplicatedMergeTree table on the server,
#              and `SYSTEM RECONNECT ZOOKEEPER` expires the session of the whole server.
# no-replicated-database: the session expiration would also interrupt the DDL worker of the database.
# no-shared-merge-tree: the test is about the cleanup thread of ReplicatedMergeTree.

# The cleanup thread removes old parts in chunks of `old_parts_removal_chunk_size` and checks for a shutdown
# between the chunks. Neither the partial shutdown after a Keeper session expiration nor a full shutdown
# (`DETACH TABLE`) must wait for the removal of the whole batch. The parts that are left are still in
# ZooKeeper, so they are removed by a later cleanup, also after the table is attached again, and they
# must not end up in `detached/ignored_*`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FAILPOINT=rmt_cleanup_pause_before_removing_chunk_of_old_parts

trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FAILPOINT"' EXIT

function is_readonly()
{
    $CLICKHOUSE_CLIENT -q "SELECT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = '$1'"
}

function is_active()
{
    $CLICKHOUSE_CLIENT -q "SELECT count() FROM system.zookeeper
        WHERE path = '/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/$1/replicas/r1' AND name = 'is_active'"
}

# Old parts in any state: selecting `_state` makes `system.parts` return the parts in the `Deleting` state too.
function old_parts()
{
    $CLICKHOUSE_CLIENT -q "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = '$1' AND _state != 'Active'"
}

# Creates the table and pauses its cleanup before the first chunk of old parts.
function prepare()
{
    local table=$1
    $CLICKHOUSE_CLIENT -q "
        CREATE TABLE $table (x UInt64)
        ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/$table', 'r1') ORDER BY x
        SETTINGS old_parts_lifetime = 1, cleanup_delay_period = 1, max_cleanup_delay_period = 1,
            cleanup_delay_period_random_add = 0, cleanup_thread_preferred_points_per_iteration = 0,
            old_parts_removal_chunk_size = 1;
        SYSTEM STOP MERGES $table;
    "
    for i in {0..9}; do
        $CLICKHOUSE_CLIENT -q "INSERT INTO $table VALUES ($i)"
    done

    # A background merge may take some of the parts before OPTIMIZE does, so the number of old parts is not fixed.
    $CLICKHOUSE_CLIENT -q "
        SYSTEM ENABLE FAILPOINT $FAILPOINT;
        SYSTEM START MERGES $table;
        OPTIMIZE TABLE $table FINAL;
        SYSTEM WAIT FAILPOINT $FAILPOINT PAUSE;
    "
}

# The parts that were left are removed by the next cleanup iterations, and nothing is detached.
function check()
{
    local table=$1
    while clickhouse_test_time_left && [[ $(old_parts $table) != 0 ]]; do
        sleep 0.5
    done

    $CLICKHOUSE_CLIENT -q "
        SELECT count(), sum(x) FROM $table;
        SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/$table/replicas/r1/parts';
        SELECT count() FROM system.detached_parts WHERE database = currentDatabase() AND table = '$table';
    "
}

echo "partial shutdown"
prepare t_partial
old_parts_before=$(old_parts t_partial)

# Expire the session. The restarting thread starts a partial shutdown, which waits for the paused cleanup.
$CLICKHOUSE_CLIENT -q "SYSTEM RECONNECT ZOOKEEPER"
while clickhouse_test_time_left && [[ $(is_readonly t_partial) != 1 ]]; do
    sleep 0.1
done

# Resume once. If the cleanup kept removing the batch, it would pause again and the table would stay readonly.
$CLICKHOUSE_CLIENT -q "SYSTEM NOTIFY FAILPOINT $FAILPOINT"
for _ in {1..600}; do
    [[ $(is_readonly t_partial) == 0 ]] && break
    sleep 0.1
done
if [[ $(is_readonly t_partial) != 0 ]]; then
    echo "The table stays readonly while the cleanup thread removes old parts"
fi

# The failpoint is still enabled, so the cleanup could not remove any part after the single resume above.
if [[ $old_parts_before -ge 2 && $(old_parts t_partial) == "$old_parts_before" ]]; then
    echo "old parts are kept"
else
    echo "old parts before the partial shutdown: $old_parts_before, after: $(old_parts t_partial)"
fi

$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FAILPOINT"
check t_partial

echo "full shutdown"
prepare t_full

# The full shutdown waits for the paused cleanup. It has started once the replica is no longer active.
$CLICKHOUSE_CLIENT -q "DETACH TABLE t_full" &
detach_pid=$!
while clickhouse_test_time_left && [[ $(is_active t_full) != 0 ]]; do
    sleep 0.1
done

# Resume once: the cleanup sees the shutdown and leaves all parts, so the detach finishes.
$CLICKHOUSE_CLIENT -q "SYSTEM NOTIFY FAILPOINT $FAILPOINT"
wait $detach_pid

$CLICKHOUSE_CLIENT -q "
    SYSTEM FLUSH LOGS part_log;
    SELECT 'removed before detach', count() FROM system.part_log
    WHERE database = currentDatabase() AND table = 't_full' AND event_type = 'RemovePart';
    SYSTEM DISABLE FAILPOINT $FAILPOINT;
    ATTACH TABLE t_full;
"
check t_full

$CLICKHOUSE_CLIENT -q "DROP TABLE t_partial SYNC; DROP TABLE t_full SYNC"
