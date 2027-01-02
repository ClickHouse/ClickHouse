#!/usr/bin/env bash
# Tags: no-replicated-database, no-shared-catalog, no-shared-merge-tree
# The test drives individual replicas and the leader's cleanup of patch parts.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A replica keeps a patch part until it has executed the merge that applied the patch.

function wait_for_drop_on_leader()
{
    local dropped
    for _ in {1..120}; do
        dropped=$($CLICKHOUSE_CLIENT --query "
            SELECT count() = 0 FROM system.parts
            WHERE database = currentDatabase() AND table = 't_r1' AND active AND startsWith(name, 'patch-')")
        [[ $dropped == 1 ]] && break
        sleep 0.5
    done
    echo "patch dropped on t_r1: $dropped"
}

for r in 1 2; do
    $CLICKHOUSE_CLIENT --query "
        DROP TABLE IF EXISTS t_r$r SYNC;
        CREATE TABLE t_r$r (id UInt64, val UInt64)
        ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_patch_drop_merge', 'r$r') ORDER BY id
        SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1,
            remove_unused_patch_parts = 1, apply_patches_on_merge = 1,
            cleanup_delay_period = 1, max_cleanup_delay_period = 1, cleanup_delay_period_random_add = 0,
            replicated_can_become_leader = $((r == 1))"
done

$CLICKHOUSE_CLIENT --query "
    SET insert_keeper_fault_injection_probability = 0;
    SYSTEM STOP MERGES t_r2;
    INSERT INTO t_r1 VALUES (1, 100), (2, 200);
    UPDATE t_r1 SET val = 999 WHERE id = 1 SETTINGS enable_lightweight_update = 1;
    SYSTEM SYNC REPLICA t_r2 LIGHTWEIGHT;
    OPTIMIZE TABLE t_r1 FINAL SETTINGS alter_sync = 1, optimize_throw_if_noop = 1;
"

# The leader t_r1 has dropped the applied patch, so the DROP_PART is in the log; wait until t_r2 has executed or postponed it.
wait_for_drop_on_leader

$CLICKHOUSE_CLIENT --query "SYSTEM SYNC REPLICA t_r2 PULL"
for _ in {1..120}; do
    handled=$($CLICKHOUSE_CLIENT --query "
        SELECT countIf(postpone_reason = '') = 0 FROM system.replication_queue
        WHERE database = currentDatabase() AND table = 't_r2' AND type = 'DROP_PART'")
    [[ $handled == 1 ]] && break
    sleep 0.5
done

$CLICKHOUSE_CLIENT --query "
    SELECT type FROM system.replication_queue WHERE database = currentDatabase() AND table = 't_r2' ORDER BY type::String;
    SELECT * FROM t_r2 ORDER BY id;
    SYSTEM START MERGES t_r2;
"
# The merge runs, then the postponed DROP_PART.
$CLICKHOUSE_CLIENT --receive_timeout 60 --query "SYSTEM SYNC REPLICA t_r2"
$CLICKHOUSE_CLIENT --query "
    SELECT * FROM t_r2 ORDER BY id;
    SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 't_r2' AND active AND startsWith(name, 'patch-');
"

# A merge of a part that already has the patch does not hold the drop.
$CLICKHOUSE_CLIENT --query "
    SET insert_keeper_fault_injection_probability = 0;
    ALTER TABLE t_r1 MODIFY SETTING remove_unused_patch_parts = 0;
    UPDATE t_r1 SET val = 1000 WHERE id = 1 SETTINGS enable_lightweight_update = 1;
    OPTIMIZE TABLE t_r1 FINAL SETTINGS alter_sync = 2, optimize_throw_if_noop = 1;
    SYSTEM STOP MERGES t_r2;
    INSERT INTO t_r1 VALUES (3, 300);
    OPTIMIZE TABLE t_r1 FINAL SETTINGS alter_sync = 1, optimize_throw_if_noop = 1;
    ALTER TABLE t_r1 MODIFY SETTING remove_unused_patch_parts = 1;
"
wait_for_drop_on_leader
$CLICKHOUSE_CLIENT --receive_timeout 60 --query "SYSTEM SYNC REPLICA t_r2 LIGHTWEIGHT"

# Nor does a merge whose result has been fetched in place of a source part.
$CLICKHOUSE_CLIENT --query "
    SET insert_keeper_fault_injection_probability = 0;
    SYSTEM STOP REPLICATION QUEUES t_r2;
    INSERT INTO t_r1 VALUES (4, 400);
    UPDATE t_r1 SET val = 2000 WHERE id = 1 SETTINGS enable_lightweight_update = 1;
    OPTIMIZE TABLE t_r1 FINAL SETTINGS alter_sync = 1, optimize_throw_if_noop = 1;
"
wait_for_drop_on_leader
$CLICKHOUSE_CLIENT --query "
    SYSTEM SYNC REPLICA t_r2 PULL;
    SYSTEM START REPLICATION QUEUES t_r2;
"
$CLICKHOUSE_CLIENT --receive_timeout 60 --query "SYSTEM SYNC REPLICA t_r2 LIGHTWEIGHT"
$CLICKHOUSE_CLIENT --query "
    SELECT type FROM system.replication_queue WHERE database = currentDatabase() AND table = 't_r2' ORDER BY type::String;
    SELECT * FROM t_r2 ORDER BY id;
    DROP TABLE t_r1 SYNC;
    DROP TABLE t_r2 SYNC;
"
