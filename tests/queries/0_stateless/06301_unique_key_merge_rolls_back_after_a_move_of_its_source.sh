#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-ordinary-database, no-replicated-database, no-shared-merge-tree, no-random-detach
# no-random-detach: reattach waits for a merge and a move paused at fail points
# A UNIQUE KEY merge rolls back after the background mover copied its sources, one before and one after it registered their removal.
#   1. all_1_1_0, replaced by its copy before the rollback: red if the rollback restores a replaced part (the server aborts)
#   2. all_2_2_0, copied with the merge's removal: red if the move swaps that copy in (all_2_2_0 on disk2_move_factor_1)

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

CLIENT="$CLICKHOUSE_CLIENT --enable_unique_key 1 --async_insert 0 --max_execution_time 120"
MOVE_PAUSE=stop_moving_part_before_swap_with_active
MERGE_PAUSE=unique_key_merge_pause_before_commit
INSERT_PAUSE=unique_key_insert_pause_before_commit
MERGE_THROW=unique_key_merge_throw_before_publish
cleanup() { for f in $MOVE_PAUSE $MERGE_PAUSE $INSERT_PAUSE $MERGE_THROW; do $CLIENT -q "SYSTEM DISABLE FAILPOINT $f"; done; wait; }
trap cleanup EXIT

# At move_factor 1.0 the background mover takes every part of the first volume
$CLIENT -q "CREATE TABLE t (k UInt32) ENGINE = MergeTree ORDER BY k UNIQUE KEY (k)
    SETTINGS storage_policy = 'policy_move_factor_1', merge_selector_algorithm = 'Manual'"
$CLIENT -q "SYSTEM STOP MOVES t"
$CLIENT -q "INSERT INTO t SELECT number FROM numbers(10)"
$CLIENT -q "INSERT INTO t SELECT number FROM numbers(10, 1000)"

# The mover copies the smaller all_1_1_0 first and stops before the swap; the merge of both parts stops before its commit
$CLIENT -q "SYSTEM ENABLE FAILPOINT $MOVE_PAUSE"
$CLIENT -q "SYSTEM START MOVES t"
$CLIENT -q "SYSTEM WAIT FAILPOINT $MOVE_PAUSE PAUSE"
$CLIENT -q "SYSTEM ENABLE FAILPOINT $MERGE_PAUSE"
$CLIENT -q "SYSTEM SCHEDULE MERGE t PARTS 'all_1_1_0', 'all_2_2_0'"
$CLIENT -q "SYSTEM WAIT FAILPOINT $MERGE_PAUSE PAUSE"

# An INSERT holds the partition guard, so the merge registers the removal of its sources and waits
$CLIENT -q "SYSTEM ENABLE FAILPOINT $INSERT_PAUSE"
$CLIENT -q "INSERT INTO t SELECT number FROM numbers(1010, 5)" & insert_pid=$!
$CLIENT -q "SYSTEM WAIT FAILPOINT $INSERT_PAUSE PAUSE"
$CLIENT -q "SYSTEM ENABLE FAILPOINT $MERGE_THROW"
$CLIENT -q "SYSTEM DISABLE FAILPOINT $MERGE_PAUSE"
for _ in {1..600}; do
    [ "$($CLIENT -q "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 't'
        AND name = 'all_2_2_0' AND active AND removal_tid.1 != 0")" = 1 ] && break
    sleep 0.1
done

# The mover swaps all_1_1_0 and copies all_2_2_0
$CLIENT -q "SYSTEM DISABLE FAILPOINT $MOVE_PAUSE"
for _ in {1..600}; do
    [ "$($CLIENT -q "SELECT count() FROM system.moves WHERE database = currentDatabase() AND table = 't'")" = 0 ] && break
    sleep 0.1
done
$CLIENT -q "SELECT name, disk_name FROM system.parts
    WHERE database = currentDatabase() AND table = 't' AND active AND name IN ('all_1_1_0', 'all_2_2_0') ORDER BY name"

# The merge fails once the INSERT commits; its retry merges what the rollback left
$CLIENT -q "SYSTEM DISABLE FAILPOINT $INSERT_PAUSE"
wait "$insert_pid"
$CLIENT -q "SYSTEM SYNC MERGES t"
$CLIENT -q "SYSTEM FLUSH LOGS part_log"
$CLIENT -q "SELECT count() FROM system.part_log
    WHERE event_date >= yesterday() AND database = currentDatabase() AND table = 't' AND part_name = 'all_1_2_1'
    AND event_type = 'MergePartsStart'"
$CLIENT -q "SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active ORDER BY name"
$CLIENT -q "SELECT count(), uniqExact(k) FROM t"
$CLIENT -q "DROP TABLE t"
