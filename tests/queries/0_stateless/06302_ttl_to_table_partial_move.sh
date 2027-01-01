#!/usr/bin/env bash
# Tags: zookeeper, no-parallel, no-fasttest, no-replicated-database, no-shared-merge-tree
# ^ no-parallel: the fail points are global, and a `MOVE PARTITION` of another test could hit them.
#   no-fasttest: tests that arm a fail point must not run in the fast test, where they would run alone.
#   no-replicated-database: the test creates the replicas itself, with explicit Keeper paths.
#   no-shared-merge-tree: the rule is run by `StorageMergeTree` and `StorageReplicatedMergeTree` only.

# A move of `TTL ... TO TABLE` that is stopped by `SYSTEM STOP MOVES` before its commit does not commit. On
# `ReplicatedMergeTree`, a replica without the executor node does not move. A row that has not expired, inserted into a
# partition after its move was scheduled, stops the move. So do a mutation started and a rule removed or
# extended then.
# A move of `TTL ... TO TABLE` that fails after the destination got the rows leaves them in both tables. The rule does
# not move that partition again, so the destination has one copy, and it keeps moving the other partitions.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

CLIENT="$CLICKHOUSE_CLIENT --enable_ttl_to_table=1"

function disarm()
{
    $CLICKHOUSE_CLIENT -q "
        SYSTEM DISABLE FAILPOINT ttl_to_table_pause_when_not_allowed;
        SYSTEM DISABLE FAILPOINT ttl_to_table_pause_before_move;
        SYSTEM DISABLE FAILPOINT mt_move_partition_pause_before_commit;
        SYSTEM DISABLE FAILPOINT rmt_move_partition_pause_before_commit;
        SYSTEM DISABLE FAILPOINT mt_throw_after_renaming_empty_parts;
        SYSTEM DISABLE FAILPOINT rmt_move_partition_to_table_throw_before_drop_range;"
}
trap disarm EXIT

# Waits at most 60 seconds for a query to return a value.
function wait_for()
{
    for _ in {1..120}; do
        [ "$($CLICKHOUSE_CLIENT -q "$1")" == "$2" ] && return
        sleep 0.5
    done
    echo "Timeout waiting for '$1' to return '$2'"
}

# Waits until the resumed move has returned, before `SYSTEM START MOVES` lets it go on. No move is scheduled while
# moves are stopped.
function wait_for_moves_to_finish()
{
    wait_for "SELECT value FROM system.metrics WHERE metric = 'BackgroundMovePoolTask'" 0
}

echo "a move stopped before its commit does not commit (MergeTree)"
$CLIENT -q "
    CREATE TABLE dst_stop (d Date, x UInt64) ENGINE = MergeTree PARTITION BY d ORDER BY x;
    CREATE TABLE src_stop (d Date, x UInt64) ENGINE = MergeTree PARTITION BY d ORDER BY x TTL d + INTERVAL 1 DAY TO TABLE dst_stop;
    SYSTEM STOP MOVES src_stop;
    INSERT INTO src_stop VALUES ('2020-01-01', 1), ('2020-01-02', 2);
    SYSTEM ENABLE FAILPOINT mt_move_partition_pause_before_commit;
    SYSTEM START MOVES src_stop;
    SYSTEM WAIT FAILPOINT mt_move_partition_pause_before_commit PAUSE;
    SYSTEM STOP MOVES src_stop;
    SYSTEM NOTIFY FAILPOINT mt_move_partition_pause_before_commit;
"
wait_for_moves_to_finish
$CLICKHOUSE_CLIENT -q "
    SYSTEM ENABLE FAILPOINT ttl_to_table_pause_before_move;
    SYSTEM START MOVES src_stop;
    SYSTEM WAIT FAILPOINT ttl_to_table_pause_before_move PAUSE;
"
$CLICKHOUSE_CLIENT -q "
    SELECT 'stopped before commit', (SELECT count() FROM src_stop), (SELECT count() FROM dst_stop);
    SYSTEM NOTIFY FAILPOINT ttl_to_table_pause_before_move;
"
wait_for "SELECT count() FROM dst_stop" 2
wait_for "SELECT count() FROM src_stop" 0
$CLICKHOUSE_CLIENT -q "
    SELECT 'after START MOVES', (SELECT count() FROM src_stop), (SELECT count() FROM dst_stop);
    DROP TABLE src_stop SYNC;
    DROP TABLE dst_stop SYNC;
"

echo "only the executor moves, and a move stopped before its commit does not commit (ReplicatedMergeTree)"
$CLIENT -q "
    CREATE TABLE dst_stop_r1 (d Date, x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/ttl_dst_stop', 'r1') PARTITION BY d ORDER BY x;
    CREATE TABLE dst_stop_r2 (d Date, x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/ttl_dst_stop', 'r2') PARTITION BY d ORDER BY x;
    CREATE TABLE src_stop_r1 (d Date, x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/ttl_src_stop', 'r1') PARTITION BY d ORDER BY x
        TTL d + INTERVAL 1 DAY TO TABLE dst_stop_r1;
    CREATE TABLE src_stop_r2 (d Date, x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/ttl_src_stop', 'r2') PARTITION BY d ORDER BY x
        TTL d + INTERVAL 1 DAY TO TABLE dst_stop_r1;
    SYSTEM STOP MOVES src_stop_r1;
    SYSTEM STOP MOVES src_stop_r2;
    INSERT INTO src_stop_r1 VALUES ('2020-01-01', 1), ('2020-01-02', 2);
    SYSTEM SYNC REPLICA src_stop_r2;
    SYSTEM ENABLE FAILPOINT ttl_to_table_pause_before_move;
    SYSTEM START MOVES src_stop_r1;
    SYSTEM START MOVES src_stop_r2;
    SYSTEM WAIT FAILPOINT ttl_to_table_pause_before_move PAUSE;
"
executor=$($CLICKHOUSE_CLIENT -q "SELECT value FROM system.zookeeper WHERE path = '/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/ttl_src_stop' AND name = 'ttl_to_table_executor'")
other=r1
[ "$executor" == "r1" ] && other=r2
$CLICKHOUSE_CLIENT -q "
    SYSTEM ENABLE FAILPOINT ttl_to_table_pause_when_not_allowed;
    SYSTEM START MOVES src_stop_$other;
    SYSTEM WAIT FAILPOINT ttl_to_table_pause_when_not_allowed PAUSE;
    SYSTEM NOTIFY FAILPOINT ttl_to_table_pause_when_not_allowed;
"
$CLICKHOUSE_CLIENT -q "
    SYSTEM SYNC REPLICA dst_stop_r1;
    SYSTEM SYNC REPLICA dst_stop_r2;
    SELECT 'while the executor waits', (SELECT count() FROM dst_stop_r1), (SELECT count() FROM dst_stop_r2);
    SYSTEM ENABLE FAILPOINT rmt_move_partition_pause_before_commit;
    SYSTEM NOTIFY FAILPOINT ttl_to_table_pause_before_move;
    SYSTEM WAIT FAILPOINT rmt_move_partition_pause_before_commit PAUSE;
    SYSTEM STOP MOVES src_stop_r1;
    SYSTEM STOP MOVES src_stop_r2;
    SYSTEM NOTIFY FAILPOINT rmt_move_partition_pause_before_commit;
"
wait_for_moves_to_finish
$CLICKHOUSE_CLIENT -q "
    SYSTEM ENABLE FAILPOINT ttl_to_table_pause_before_move;
    SYSTEM START MOVES src_stop_r1;
    SYSTEM START MOVES src_stop_r2;
    SYSTEM WAIT FAILPOINT ttl_to_table_pause_before_move PAUSE;
"
$CLICKHOUSE_CLIENT -q "
    SYSTEM SYNC REPLICA src_stop_$other;
    SYSTEM SYNC REPLICA dst_stop_r1;
    SYSTEM SYNC REPLICA dst_stop_r2;
    SELECT 'stopped before commit', (SELECT count() FROM src_stop_$other), (SELECT count() FROM dst_stop_r1), (SELECT count() FROM dst_stop_r2);
    SYSTEM NOTIFY FAILPOINT ttl_to_table_pause_before_move;
"
wait_for "SELECT count() FROM dst_stop_r1" 2
wait_for "SELECT count() FROM src_stop_$other" 0
$CLICKHOUSE_CLIENT -q "
    SYSTEM SYNC REPLICA src_stop_$other;
    SYSTEM SYNC REPLICA dst_stop_r2;
    SELECT 'after START MOVES', (SELECT count() FROM src_stop_$other), (SELECT count() FROM dst_stop_r1), (SELECT count() FROM dst_stop_r2);
    DROP TABLE src_stop_r1 SYNC;
    DROP TABLE src_stop_r2 SYNC;
    DROP TABLE dst_stop_r1 SYNC;
    DROP TABLE dst_stop_r2 SYNC;
"

# 20200101 is scheduled first and gets a row that has not expired while the move waits. 20200102 is moved after it.
echo "a row that has not expired, inserted after the move was scheduled, stops it (MergeTree)"
$CLIENT -q "
    CREATE TABLE dst_late (d Date, ts DateTime, x UInt64) ENGINE = MergeTree PARTITION BY d ORDER BY x;
    CREATE TABLE src_late (d Date, ts DateTime, x UInt64) ENGINE = MergeTree PARTITION BY d ORDER BY x
        TTL ts + INTERVAL 1 DAY TO TABLE dst_late;
    SYSTEM STOP MOVES src_late;
    INSERT INTO src_late VALUES ('2020-01-01', '2020-01-01 00:00:00', 1), ('2020-01-02', '2020-01-02 00:00:00', 3);
    SYSTEM ENABLE FAILPOINT ttl_to_table_pause_before_move;
    SYSTEM START MOVES src_late;
    SYSTEM WAIT FAILPOINT ttl_to_table_pause_before_move PAUSE;
    INSERT INTO src_late VALUES ('2020-01-01', now() + INTERVAL 1000 DAY, 2);
    SYSTEM NOTIFY FAILPOINT ttl_to_table_pause_before_move;
"
wait_for "SELECT has(groupArray(x), 3) FROM dst_late" 1
$CLICKHOUSE_CLIENT -q "
    SELECT 'src', groupArraySorted(10)(x) FROM src_late;
    SELECT 'dst', groupArraySorted(10)(x) FROM dst_late;
    DROP TABLE src_late SYNC;
    DROP TABLE dst_late SYNC;
"

# 20200101 is scheduled first and gets a mutation while the move waits before its commit. 20200102 is moved after it.
echo "a mutation started after the move was scheduled stops it (MergeTree)"
$CLIENT -q "
    CREATE TABLE dst_mut (d Date, x UInt64, y UInt64) ENGINE = MergeTree PARTITION BY d ORDER BY x;
    CREATE TABLE src_mut (d Date, x UInt64, y UInt64) ENGINE = MergeTree PARTITION BY d ORDER BY x TTL d + INTERVAL 1 DAY TO TABLE dst_mut;
    SYSTEM STOP MERGES src_mut;
    SYSTEM STOP MOVES src_mut;
    INSERT INTO src_mut VALUES ('2020-01-01', 1, 0), ('2020-01-02', 3, 0);
    SYSTEM ENABLE FAILPOINT mt_move_partition_pause_before_commit;
    SYSTEM START MOVES src_mut;
    SYSTEM WAIT FAILPOINT mt_move_partition_pause_before_commit PAUSE;
    ALTER TABLE src_mut UPDATE y = 42 IN PARTITION '2020-01-01' WHERE 1 SETTINGS mutations_sync = 0;
    SYSTEM NOTIFY FAILPOINT mt_move_partition_pause_before_commit;
"
wait_for "SELECT has(groupArray(x), 3) FROM dst_mut" 1
$CLICKHOUSE_CLIENT -q "
    SELECT 'src', groupArraySorted(10)(x) FROM src_mut;
    SELECT 'dst', groupArraySorted(10)(x) FROM dst_mut;
    SYSTEM START MERGES src_mut;
"
wait_for "SELECT count() FROM dst_mut" 2
$CLICKHOUSE_CLIENT -q "
    SELECT 'dst after the mutation', groupArraySorted(10)((x, y)) FROM dst_mut;
    DROP TABLE src_mut SYNC;
    DROP TABLE dst_mut SYNC;
"

echo "a rule removed while the move waits before its commit stops it (MergeTree)"
$CLIENT -q "
    CREATE TABLE dst_rm (d Date, x UInt64) ENGINE = MergeTree PARTITION BY d ORDER BY x;
    CREATE TABLE src_rm (d Date, x UInt64) ENGINE = MergeTree PARTITION BY d ORDER BY x TTL d + INTERVAL 1 DAY TO TABLE dst_rm;
    SYSTEM STOP MOVES src_rm;
    INSERT INTO src_rm VALUES ('2020-01-01', 1);
    SYSTEM ENABLE FAILPOINT mt_move_partition_pause_before_commit;
    SYSTEM START MOVES src_rm;
    SYSTEM WAIT FAILPOINT mt_move_partition_pause_before_commit PAUSE;
    ALTER TABLE src_rm REMOVE TTL;
    SYSTEM NOTIFY FAILPOINT mt_move_partition_pause_before_commit;
"
wait_for_moves_to_finish
$CLICKHOUSE_CLIENT -q "
    SELECT 'src', groupArraySorted(10)(x) FROM src_rm;
    SELECT 'dst', groupArraySorted(10)(x) FROM dst_rm;
    DROP TABLE src_rm SYNC;
    DROP TABLE dst_rm SYNC;
"

echo "a TTL extended while the move waits before its commit stops it (MergeTree)"
$CLIENT -q "
    CREATE TABLE dst_ext (d Date, x UInt64) ENGINE = MergeTree PARTITION BY d ORDER BY x;
    CREATE TABLE src_ext (d Date, x UInt64) ENGINE = MergeTree PARTITION BY d ORDER BY x TTL d + INTERVAL 1 DAY TO TABLE dst_ext;
    SYSTEM STOP MOVES src_ext;
    INSERT INTO src_ext VALUES ('2020-01-01', 1);
    SYSTEM ENABLE FAILPOINT mt_move_partition_pause_before_commit;
    SYSTEM START MOVES src_ext;
    SYSTEM WAIT FAILPOINT mt_move_partition_pause_before_commit PAUSE;
    ALTER TABLE src_ext MODIFY TTL d + INTERVAL 100000 DAY TO TABLE dst_ext SETTINGS materialize_ttl_after_modify = 0;
    SYSTEM NOTIFY FAILPOINT mt_move_partition_pause_before_commit;
"
wait_for_moves_to_finish
$CLICKHOUSE_CLIENT -q "
    SELECT 'src', groupArraySorted(10)(x) FROM src_ext;
    SELECT 'dst', groupArraySorted(10)(x) FROM dst_ext;
    DROP TABLE src_ext SYNC;
    DROP TABLE dst_ext SYNC;
"

echo "a TTL extended while the move waits before its commit stops it (ReplicatedMergeTree)"
$CLIENT -q "
    CREATE TABLE dst_ext_r (d Date, x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/ttl_dst_ext', 'r1') PARTITION BY d ORDER BY x;
    CREATE TABLE src_ext_r (d Date, x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/ttl_src_ext', 'r1') PARTITION BY d ORDER BY x
        TTL d + INTERVAL 1 DAY TO TABLE dst_ext_r;
    SYSTEM STOP MOVES src_ext_r;
    INSERT INTO src_ext_r VALUES ('2020-01-01', 1);
    SYSTEM ENABLE FAILPOINT rmt_move_partition_pause_before_commit;
    SYSTEM START MOVES src_ext_r;
    SYSTEM WAIT FAILPOINT rmt_move_partition_pause_before_commit PAUSE;
    ALTER TABLE src_ext_r MODIFY TTL d + INTERVAL 100000 DAY TO TABLE dst_ext_r SETTINGS materialize_ttl_after_modify = 0, alter_sync = 1;
    SYSTEM NOTIFY FAILPOINT rmt_move_partition_pause_before_commit;
"
wait_for_moves_to_finish
$CLICKHOUSE_CLIENT -q "
    SELECT 'src', groupArraySorted(10)(x) FROM src_ext_r;
    SELECT 'dst', groupArraySorted(10)(x) FROM dst_ext_r;
    DROP TABLE src_ext_r SYNC;
    DROP TABLE dst_ext_r SYNC;
"

echo "a row that has not expired, inserted after the move was scheduled, stops it (ReplicatedMergeTree)"
# The executor processes its queue before the move goes on, so the move checks the rows, not the queue.
$CLIENT -q "
    CREATE TABLE dst_late_r1 (d Date, ts DateTime, x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/ttl_dst_late', 'r1') PARTITION BY d ORDER BY x;
    CREATE TABLE dst_late_r2 (d Date, ts DateTime, x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/ttl_dst_late', 'r2') PARTITION BY d ORDER BY x;
    CREATE TABLE src_late_r1 (d Date, ts DateTime, x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/ttl_src_late', 'r1') PARTITION BY d ORDER BY x
        TTL ts + INTERVAL 1 DAY TO TABLE dst_late_r1;
    CREATE TABLE src_late_r2 (d Date, ts DateTime, x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/ttl_src_late', 'r2') PARTITION BY d ORDER BY x
        TTL ts + INTERVAL 1 DAY TO TABLE dst_late_r1;
    SYSTEM STOP MERGES src_late_r1;
    SYSTEM STOP MERGES src_late_r2;
    SYSTEM STOP MOVES src_late_r1;
    SYSTEM STOP MOVES src_late_r2;
    INSERT INTO src_late_r1 VALUES ('2020-01-01', '2020-01-01 00:00:00', 1), ('2020-01-02', '2020-01-02 00:00:00', 3);
    SYSTEM SYNC REPLICA src_late_r2;
    SYSTEM ENABLE FAILPOINT ttl_to_table_pause_before_move;
    SYSTEM START MOVES src_late_r1;
    SYSTEM START MOVES src_late_r2;
    SYSTEM WAIT FAILPOINT ttl_to_table_pause_before_move PAUSE;
"
executor=$($CLICKHOUSE_CLIENT -q "SELECT value FROM system.zookeeper WHERE path = '/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/ttl_src_late' AND name = 'ttl_to_table_executor'")
other=r1
[ "$executor" == "r1" ] && other=r2
$CLIENT -q "
    INSERT INTO src_late_$executor VALUES ('2020-01-01', now() + INTERVAL 1000 DAY, 2);
    SYSTEM SYNC REPLICA src_late_$executor;
    SYSTEM NOTIFY FAILPOINT ttl_to_table_pause_before_move;
"
wait_for "SELECT has(groupArray(x), 3) FROM dst_late_r1" 1
$CLICKHOUSE_CLIENT -q "
    SYSTEM SYNC REPLICA src_late_$other;
    SYSTEM SYNC REPLICA dst_late_r2;
    SELECT 'src of the executor', groupArraySorted(10)(x) FROM src_late_$executor;
    SELECT 'src of the other replica', groupArraySorted(10)(x) FROM src_late_$other;
    SELECT 'dst_r1', groupArraySorted(10)(x) FROM dst_late_r1;
    SELECT 'dst_r2', groupArraySorted(10)(x) FROM dst_late_r2;
    DROP TABLE src_late_r1 SYNC;
    DROP TABLE src_late_r2 SYNC;
    DROP TABLE dst_late_r1 SYNC;
    DROP TABLE dst_late_r2 SYNC;
"

echo "MergeTree"
$CLIENT -q "
    CREATE TABLE dst (d Date, x UInt64) ENGINE = MergeTree PARTITION BY d ORDER BY x;
    CREATE TABLE src (d Date, x UInt64) ENGINE = MergeTree PARTITION BY d ORDER BY x TTL d + INTERVAL 1 DAY TO TABLE dst;
    SYSTEM STOP MOVES src;
    INSERT INTO src VALUES ('2020-01-01', 1);
    SYSTEM ENABLE FAILPOINT mt_throw_after_renaming_empty_parts;
    SYSTEM START MOVES src;
"
wait_for "SELECT count() FROM dst" 1
$CLICKHOUSE_CLIENT -q "SYSTEM STOP MOVES src; INSERT INTO src VALUES ('2020-01-02', 2); SYSTEM START MOVES src"
wait_for "SELECT count() FROM dst" 2
$CLICKHOUSE_CLIENT -q "
    SELECT 'src', groupArraySorted(10)(x) FROM src;
    SELECT 'dst', groupArraySorted(10)(x) FROM dst;
    ALTER TABLE src DROP PARTITION ID '20200101';
    SELECT 'src after DROP PARTITION', groupArraySorted(10)(x) FROM src;
"

echo "ReplicatedMergeTree"
$CLIENT -q "
    CREATE TABLE dst_r1 (d Date, x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/ttl_dst', 'r1') PARTITION BY d ORDER BY x;
    CREATE TABLE dst_r2 (d Date, x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/ttl_dst', 'r2') PARTITION BY d ORDER BY x;
    CREATE TABLE src_r1 (d Date, x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/ttl_src', 'r1') PARTITION BY d ORDER BY x
        TTL d + INTERVAL 1 DAY TO TABLE dst_r1;
    CREATE TABLE src_r2 (d Date, x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/ttl_src', 'r2') PARTITION BY d ORDER BY x
        TTL d + INTERVAL 1 DAY TO TABLE dst_r1;
    SYSTEM STOP MOVES src_r1;
    SYSTEM STOP MOVES src_r2;
    INSERT INTO src_r1 VALUES ('2020-01-01', 1);
    SYSTEM SYNC REPLICA src_r2;
    SYSTEM ENABLE FAILPOINT rmt_move_partition_to_table_throw_before_drop_range;
    SYSTEM START MOVES src_r1;
    SYSTEM START MOVES src_r2;
"
wait_for "SELECT count() FROM dst_r1" 1
$CLICKHOUSE_CLIENT -q "
    SYSTEM STOP MOVES src_r1;
    SYSTEM STOP MOVES src_r2;
    INSERT INTO src_r1 VALUES ('2020-01-02', 2);
    SYSTEM SYNC REPLICA src_r2;
    SYSTEM START MOVES src_r1;
    SYSTEM START MOVES src_r2;
"
wait_for "SELECT count() FROM dst_r1" 2
wait_for "SELECT count() FROM src_r1 WHERE x = 2" 0
wait_for "SELECT count() FROM src_r2 WHERE x = 2" 0
executor=$($CLICKHOUSE_CLIENT -q "SELECT value FROM system.zookeeper WHERE path = '/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/ttl_src' AND name = 'ttl_to_table_executor'")
other=r1
[ "$executor" == "r1" ] && other=r2
$CLICKHOUSE_CLIENT -q "SYSTEM SYNC REPLICA src_$other; SELECT 'the replica that did not run the move', groupArraySorted(10)(x) FROM src_$other"
$CLICKHOUSE_CLIENT -q "
    SYSTEM SYNC REPLICA dst_r1;
    SYSTEM SYNC REPLICA dst_r2;
    SELECT 'dst_r1', groupArraySorted(10)(x) FROM dst_r1;
    SELECT 'dst_r2', groupArraySorted(10)(x) FROM dst_r2;
    ALTER TABLE src_r1 DROP PARTITION ID '20200101' SETTINGS alter_sync = 2;
    SELECT 'src_r1 after DROP PARTITION', groupArraySorted(10)(x) FROM src_r1;
    SELECT 'src_r2 after DROP PARTITION', groupArraySorted(10)(x) FROM src_r2;
"

disarm
$CLICKHOUSE_CLIENT -q "
    DROP TABLE src SYNC; DROP TABLE src_r1 SYNC; DROP TABLE src_r2 SYNC;
    DROP TABLE dst SYNC; DROP TABLE dst_r1 SYNC; DROP TABLE dst_r2 SYNC;
"
