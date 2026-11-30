#!/usr/bin/env bash
# Tags: zookeeper, no-parallel, no-fasttest, no-replicated-database, no-shared-merge-tree
# no-parallel: the failpoint is hit by the cleanup of every ReplicatedMergeTree table on the server,
#              and `SYSTEM RECONNECT ZOOKEEPER` expires the session of the whole server.
# no-replicated-database: the session expiration would also interrupt the DDL worker of the database.
# no-shared-merge-tree: the test is about the cleanup thread of ReplicatedMergeTree.

# After a Keeper session expiration, the partial shutdown must not wait for the cleanup thread to remove
# a whole batch of old parts from the filesystem. The failpoint pauses before each part. Once the partial
# shutdown has started, resuming the cleanup once must be enough: the table becomes writable again, and
# no part of the batch has been removed. The skipped parts are removed by a later cleanup iteration.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FAILPOINT=rmt_cleanup_pause_before_removing_part_from_filesystem

trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FAILPOINT"' EXIT

function is_readonly()
{
    $CLICKHOUSE_CLIENT -q "SELECT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = '$1'"
}

# Old parts in any state: selecting `_state` makes `system.parts` return the parts in the `Deleting` state too.
function old_parts()
{
    $CLICKHOUSE_CLIENT -q "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = '$1' AND _state != 'Active'"
}

# 100: serial removal, 0: concurrent removal.
for threshold in 100 0; do
    table="t_$threshold"

    $CLICKHOUSE_CLIENT -q "
        CREATE TABLE $table (x UInt64)
        ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/$table', 'r1') ORDER BY x
        SETTINGS old_parts_lifetime = 1, cleanup_delay_period = 1, max_cleanup_delay_period = 1,
            cleanup_delay_period_random_add = 0, cleanup_thread_preferred_points_per_iteration = 0,
            concurrent_part_removal_threshold = $threshold, concurrent_part_removal_threshold_for_remote_disk = $threshold;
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
    "

    # The old parts are already removed from ZooKeeper, and the cleanup is about to remove the first one from the filesystem.
    $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT $FAILPOINT PAUSE"
    old_parts_before=$(old_parts $table)

    # Expire the session. The restarting thread starts a partial shutdown, which waits for the paused cleanup.
    $CLICKHOUSE_CLIENT -q "SYSTEM RECONNECT ZOOKEEPER"
    while clickhouse_test_time_left && [[ $(is_readonly $table) != 1 ]]; do
        sleep 0.1
    done

    # Resume once. Removal jobs that are paused now or start later see the partial shutdown and skip their parts.
    # If the cleanup kept removing the batch, it would pause again and the table would stay readonly.
    $CLICKHOUSE_CLIENT -q "SYSTEM NOTIFY FAILPOINT $FAILPOINT"

    for _ in {1..600}; do
        [[ $(is_readonly $table) == 0 ]] && break
        sleep 0.1
    done
    if [[ $(is_readonly $table) != 0 ]]; then
        echo "The table stays readonly while the cleanup thread removes old parts"
    fi

    # The failpoint is still enabled, so the cleanup could not remove any part after the single resume above.
    if [[ $old_parts_before -ge 2 && $(old_parts $table) == "$old_parts_before" ]]; then
        echo "old parts are kept"
    else
        echo "old parts before the partial shutdown: $old_parts_before, after: $(old_parts $table)"
    fi

    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FAILPOINT"

    # The parts skipped on the partial shutdown are removed by the next cleanup iterations.
    while clickhouse_test_time_left && [[ $(old_parts $table) != 0 ]]; do
        sleep 0.5
    done

    $CLICKHOUSE_CLIENT -q "
        SELECT count(), sum(x) FROM $table;
        SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/$table/replicas/r1/parts';
        SELECT count() FROM system.detached_parts WHERE database = currentDatabase() AND table = '$table';
    "
done
