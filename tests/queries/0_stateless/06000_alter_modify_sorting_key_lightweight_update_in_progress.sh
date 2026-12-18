#!/usr/bin/env bash
# Tags: zookeeper, no-parallel, no-fasttest, no-replicated-database, no-shared-merge-tree
# no-parallel, no-fasttest: fail points that pause every lightweight update
# no-replicated-database: the queries of a Replicated database are executed one by one
# no-shared-merge-tree: the test is about the lightweight updates of MergeTree and ReplicatedMergeTree

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A patch part of a lightweight update finds the rows to update by the sorting key that the table has when the update
# starts. An update gets its block number first and commits its patch part later, and ALTER TABLE ... MODIFY ORDER BY
# looks only for the patch parts that are committed. So the keys are not changed while an update has a block number
# and no patch part yet, and an update is refused if the keys were changed after the query was checked.
# ALTER looks for the updates again at the moment when it changes the keys: an update does not wait for ALTER,
# and its patch part can be on another replica.

FAILPOINT_BEFORE="mt_lightweight_update_pause_before_block_allocation"
FAILPOINT_AFTER="mt_lightweight_update_pause_after_block_allocation"
FAILPOINT_AFTER_REPLICATED="rmt_lightweight_update_pause_after_block_allocation"
FAILPOINT_ALTER="mt_alter_pause_before_sorting_key_change"
FAILPOINT_ALTER_REPLICATED="rmt_alter_pause_before_sorting_key_change"

# The direction of the key is fixed: with a descending key, adding a column to the end of the key changes the direction
# of the first one, and that starts a new version of the keys.
CLIENT="$CLICKHOUSE_CLIENT --allow_experimental_modify_sorting_key 1 --insert_keeper_fault_injection_probability 0 --force_primary_key_reverse_order 0"

function cleanup()
{
    for failpoint in $FAILPOINT_BEFORE $FAILPOINT_AFTER $FAILPOINT_AFTER_REPLICATED $FAILPOINT_ALTER $FAILPOINT_ALTER_REPLICATED
    do
        $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $failpoint" 2>/dev/null
    done
    wait
}
trap cleanup EXIT

function wait_for()
{
    for _ in {1..600}; do
        [ "$($CLICKHOUSE_CLIENT -q "$1")" == "$2" ] && return
        sleep 0.1
    done
    echo "timed out waiting for: $1"
}

TABLE_SETTINGS="enable_block_number_column = 1, enable_block_offset_column = 1, merge_parts_with_previous_sorting_key = 0"

$CLIENT -q "
    DROP TABLE IF EXISTS t_modify_key_lwu_progress;
    DROP TABLE IF EXISTS t_modify_key_lwu_late;
    DROP TABLE IF EXISTS t_modify_key_lwu_same_version;
    DROP TABLE IF EXISTS t_modify_key_lwu_alter;
    DROP TABLE IF EXISTS t_modify_key_lwu_r1 SYNC;
    DROP TABLE IF EXISTS t_modify_key_lwu_r2 SYNC;
    DROP TABLE IF EXISTS t_modify_key_lwu_wait_r1 SYNC;
    DROP TABLE IF EXISTS t_modify_key_lwu_wait_r2 SYNC;
    DROP TABLE IF EXISTS t_modify_key_lwu_nowait_r1 SYNC;
    DROP TABLE IF EXISTS t_modify_key_lwu_nowait_r2 SYNC;

    CREATE TABLE t_modify_key_lwu_progress (a UInt64, b UInt64, v UInt64) ENGINE = MergeTree ORDER BY a SETTINGS $TABLE_SETTINGS;
    CREATE TABLE t_modify_key_lwu_late (a UInt64, b UInt64, v UInt64) ENGINE = MergeTree ORDER BY a SETTINGS $TABLE_SETTINGS;
    CREATE TABLE t_modify_key_lwu_same_version (a UInt64, b UInt64, v UInt64) ENGINE = MergeTree ORDER BY a SETTINGS $TABLE_SETTINGS;
    CREATE TABLE t_modify_key_lwu_alter (a UInt64, b UInt64, v UInt64) ENGINE = MergeTree ORDER BY a SETTINGS $TABLE_SETTINGS;

    CREATE TABLE t_modify_key_lwu_r1 (a UInt64, b UInt64, v UInt64)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_modify_key_lwu', 'r1') ORDER BY a SETTINGS $TABLE_SETTINGS;
    CREATE TABLE t_modify_key_lwu_r2 (a UInt64, b UInt64, v UInt64)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_modify_key_lwu', 'r2') ORDER BY a SETTINGS $TABLE_SETTINGS;

    INSERT INTO t_modify_key_lwu_progress VALUES (1, 30, 0), (2, 20, 0), (3, 10, 0);
    INSERT INTO t_modify_key_lwu_late VALUES (1, 30, 0), (2, 20, 0), (3, 10, 0);
    INSERT INTO t_modify_key_lwu_same_version VALUES (1, 30, 0), (2, 20, 0), (3, 10, 0);
    INSERT INTO t_modify_key_lwu_alter VALUES (1, 30, 0), (2, 20, 0), (3, 10, 0);
    INSERT INTO t_modify_key_lwu_r1 VALUES (1, 30, 0), (2, 20, 0), (3, 10, 0);
    SYSTEM SYNC REPLICA t_modify_key_lwu_r2;
"

for name in wait nowait
do
    $CLIENT -q "
        CREATE TABLE t_modify_key_lwu_${name}_r1 (a UInt64, b UInt64, v UInt64)
        ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_modify_key_lwu_${name}', 'r1') ORDER BY a SETTINGS $TABLE_SETTINGS;
        CREATE TABLE t_modify_key_lwu_${name}_r2 (a UInt64, b UInt64, v UInt64)
        ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_modify_key_lwu_${name}', 'r2') ORDER BY a SETTINGS $TABLE_SETTINGS;

        INSERT INTO t_modify_key_lwu_${name}_r1 VALUES (1, 30, 0), (2, 20, 0), (3, 10, 0);
        SYSTEM SYNC REPLICA t_modify_key_lwu_${name}_r2;
    "
done

# ALTER on one replica is paused when it has checked everything and is about to write the new keys to Keeper.
# A lightweight update that starts on the other replica at this moment gets its block number, waits until the keys
# are changed, and is refused. $1: the tables; $2: the value of update_sequential_consistency for the update.
function run_update_during_alter()
{
    local r1="t_modify_key_lwu_${1}_r1"
    local r2="t_modify_key_lwu_${1}_r2"

    $CLIENT -q "SYSTEM ENABLE FAILPOINT $FAILPOINT_ALTER_REPLICATED"
    $CLIENT -q "ALTER TABLE $r1 MODIFY ORDER BY b SETTINGS alter_sync = 2" &
    $CLIENT -q "SYSTEM WAIT FAILPOINT $FAILPOINT_ALTER_REPLICATED PAUSE"

    $CLIENT --update_sequential_consistency "$2" -q "UPDATE $r2 SET v = v + 1 WHERE 1" 2>&1 \
        | grep -o -m1 "CANNOT_ASSIGN_ALTER\|NOT_IMPLEMENTED" | sed 's/CANNOT_ASSIGN_ALTER\|NOT_IMPLEMENTED/the update is refused/' &

    # The block number of ALTER and the block number of the update.
    wait_for "
        SELECT count() FROM system.zookeeper
        WHERE path = (SELECT zookeeper_path || '/block_numbers/all' FROM system.replicas WHERE database = currentDatabase() AND table = '$r1')
            AND startsWith(name, 'block-')" 2

    $CLIENT -q "SYSTEM DISABLE FAILPOINT $FAILPOINT_ALTER_REPLICATED"
    wait

    $CLIENT -q "
        SELECT name, sorting_key FROM system.tables WHERE database = currentDatabase() AND name IN ('$r1', '$r2') ORDER BY name;
        SELECT a, b, v FROM $r2 ORDER BY a;
        SELECT count() FROM system.parts WHERE database = currentDatabase() AND table IN ('$r1', '$r2') AND startsWith(name, 'patch');
    "
}

echo "-- MergeTree: the keys are not changed while a lightweight update has a block number and no patch part"
$CLIENT -q "SYSTEM ENABLE FAILPOINT $FAILPOINT_AFTER"
$CLIENT -q "UPDATE t_modify_key_lwu_progress SET v = v + 1 WHERE 1" &
$CLIENT -q "SYSTEM WAIT FAILPOINT $FAILPOINT_AFTER PAUSE"
$CLIENT -q "ALTER TABLE t_modify_key_lwu_progress MODIFY ORDER BY b" 2>&1 | grep -o -m1 "a lightweight update is in progress. Try again later. (CANNOT_ASSIGN_ALTER)"
$CLIENT -q "SYSTEM DISABLE FAILPOINT $FAILPOINT_AFTER"
wait

echo "-- then its patch part has to be applied"
$CLIENT -q "ALTER TABLE t_modify_key_lwu_progress MODIFY ORDER BY b" 2>&1 | grep -o -m1 "there are 1 unapplied patch parts"
$CLIENT -q "
    ALTER TABLE t_modify_key_lwu_progress APPLY PATCHES SETTINGS mutations_sync = 2;
    ALTER TABLE t_modify_key_lwu_progress MODIFY ORDER BY b;
    SELECT sorting_key FROM system.tables WHERE database = currentDatabase() AND name = 't_modify_key_lwu_progress';
    SELECT a, b, v FROM t_modify_key_lwu_progress ORDER BY a;
"

echo "-- MergeTree: a lightweight update is refused if the keys were changed before it has got a block number"
$CLIENT -q "SYSTEM ENABLE FAILPOINT $FAILPOINT_BEFORE"
$CLIENT -q "UPDATE t_modify_key_lwu_late SET v = v + 1 WHERE 1" 2>&1 | grep -o -m1 "CANNOT_ASSIGN_ALTER\|NOT_IMPLEMENTED" | sed 's/CANNOT_ASSIGN_ALTER\|NOT_IMPLEMENTED/the update is refused/' &
$CLIENT -q "SYSTEM WAIT FAILPOINT $FAILPOINT_BEFORE PAUSE"
$CLIENT -q "ALTER TABLE t_modify_key_lwu_late MODIFY ORDER BY b"
$CLIENT -q "SYSTEM DISABLE FAILPOINT $FAILPOINT_BEFORE"
wait
$CLIENT -q "
    SELECT sorting_key FROM system.tables WHERE database = currentDatabase() AND name = 't_modify_key_lwu_late';
    SELECT a, b, v FROM t_modify_key_lwu_late ORDER BY a;
    SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 't_modify_key_lwu_late' AND startsWith(name, 'patch');
"

echo "-- MergeTree: a change of the sorting key without a new version of the keys does not refuse the update"
# A column that is added by the same ALTER to the end of the sorting key leaves the existing parts as they are,
# and it starts no new version of the keys. The update takes the metadata of the table again when it has got
# its block number (the metadata that the query has cached is discarded), so its patch part is for the new sorting key.
$CLIENT -q "SYSTEM ENABLE FAILPOINT $FAILPOINT_BEFORE"
$CLIENT -q "UPDATE t_modify_key_lwu_same_version SET v = v + 1 WHERE a IN (1, 2, 3)" &
$CLIENT -q "SYSTEM WAIT FAILPOINT $FAILPOINT_BEFORE PAUSE"
$CLIENT -q "ALTER TABLE t_modify_key_lwu_same_version ADD COLUMN c UInt64, MODIFY ORDER BY (a, c)"
$CLIENT -q "SYSTEM DISABLE FAILPOINT $FAILPOINT_BEFORE"
wait
$CLIENT -q "
    SELECT sorting_key FROM system.tables WHERE database = currentDatabase() AND name = 't_modify_key_lwu_same_version';
    SELECT a, b, c, v FROM t_modify_key_lwu_same_version ORDER BY a;
"

echo "-- MergeTree: a lightweight update does not get a block number while the keys are being changed"
$CLIENT -q "SYSTEM ENABLE FAILPOINT $FAILPOINT_ALTER"
$CLIENT -q "ALTER TABLE t_modify_key_lwu_alter MODIFY ORDER BY b" &
$CLIENT -q "SYSTEM WAIT FAILPOINT $FAILPOINT_ALTER PAUSE"
$CLIENT -q "UPDATE t_modify_key_lwu_alter SET v = v + 1 WHERE 1" 2>&1 | grep -o -m1 "the sorting key of the table is being changed. Try again later. (CANNOT_ASSIGN_ALTER)"
$CLIENT -q "SYSTEM DISABLE FAILPOINT $FAILPOINT_ALTER"
wait
$CLIENT -q "
    SELECT sorting_key FROM system.tables WHERE database = currentDatabase() AND name = 't_modify_key_lwu_alter';
    SELECT a, b, v FROM t_modify_key_lwu_alter ORDER BY a;
    SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 't_modify_key_lwu_alter' AND startsWith(name, 'patch');
"

echo "-- ReplicatedMergeTree: the keys are not changed on a replica while a lightweight update is in progress on another one"
$CLIENT -q "SYSTEM STOP FETCHES t_modify_key_lwu_r2"
$CLIENT -q "SYSTEM ENABLE FAILPOINT $FAILPOINT_AFTER_REPLICATED"
$CLIENT -q "UPDATE t_modify_key_lwu_r1 SET v = v + 1 WHERE 1" &
$CLIENT -q "SYSTEM WAIT FAILPOINT $FAILPOINT_AFTER_REPLICATED PAUSE"
$CLIENT -q "ALTER TABLE t_modify_key_lwu_r2 MODIFY ORDER BY b" 2>&1 | grep -o -m1 "a lightweight update is in progress. Try again later. (CANNOT_ASSIGN_ALTER)"
$CLIENT -q "SYSTEM DISABLE FAILPOINT $FAILPOINT_AFTER_REPLICATED"
wait

echo "-- nor until the replica has got the patch part of that update"
$CLIENT -q "ALTER TABLE t_modify_key_lwu_r2 MODIFY ORDER BY b" 2>&1 | grep -o -m1 "this replica has not got the patch part"
$CLIENT -q "SYSTEM START FETCHES t_modify_key_lwu_r2"

echo "-- then its patch part has to be applied"
$CLIENT -q "SYSTEM SYNC REPLICA t_modify_key_lwu_r2"
$CLIENT -q "ALTER TABLE t_modify_key_lwu_r2 MODIFY ORDER BY b" 2>&1 | grep -o -m1 "there are 1 unapplied patch parts"
$CLIENT -q "ALTER TABLE t_modify_key_lwu_r1 APPLY PATCHES SETTINGS mutations_sync = 2"

echo "-- ReplicatedMergeTree: a lightweight update that starts while the keys are being changed waits and is refused"
run_update_during_alter wait 1

echo "-- the same without update_sequential_consistency"
run_update_during_alter nowait 0

echo "-- ReplicatedMergeTree: a replica refuses a lightweight update until it has applied the change of the keys"
$CLIENT -q "
    SYSTEM STOP REPLICATION QUEUES t_modify_key_lwu_r1;
    ALTER TABLE t_modify_key_lwu_r2 MODIFY ORDER BY b SETTINGS alter_sync = 1;
    SELECT name, sorting_key FROM system.tables WHERE database = currentDatabase() AND name LIKE 't\\_modify\\_key\\_lwu\\_r%' ORDER BY name;
"
$CLIENT -q "UPDATE t_modify_key_lwu_r1 SET v = v + 1 WHERE 1" 2>&1 | grep -o -m1 "this replica has not applied the change yet"
$CLIENT -q "
    SYSTEM START REPLICATION QUEUES t_modify_key_lwu_r1;
    SYSTEM SYNC REPLICA t_modify_key_lwu_r1;
    SELECT name, sorting_key FROM system.tables WHERE database = currentDatabase() AND name LIKE 't\\_modify\\_key\\_lwu\\_r%' ORDER BY name;
"
$CLIENT -q "UPDATE t_modify_key_lwu_r1 SET v = v + 1 WHERE 1" 2>&1 | grep -o -m1 "NOT_IMPLEMENTED"
$CLIENT -q "
    SELECT a, b, v FROM t_modify_key_lwu_r1 ORDER BY a;
    SELECT a, b, v FROM t_modify_key_lwu_r2 ORDER BY a;

    DROP TABLE t_modify_key_lwu_progress;
    DROP TABLE t_modify_key_lwu_late;
    DROP TABLE t_modify_key_lwu_same_version;
    DROP TABLE t_modify_key_lwu_alter;
    DROP TABLE t_modify_key_lwu_r1 SYNC;
    DROP TABLE t_modify_key_lwu_r2 SYNC;
    DROP TABLE t_modify_key_lwu_wait_r1 SYNC;
    DROP TABLE t_modify_key_lwu_wait_r2 SYNC;
    DROP TABLE t_modify_key_lwu_nowait_r1 SYNC;
    DROP TABLE t_modify_key_lwu_nowait_r2 SYNC;
"
