#!/usr/bin/env bash
# Tags: no-parallel, no-shared-merge-tree, no-fasttest
# no-parallel: enables mt_merge_task_pause_in_prepare_with_patches, which is server wide, so while
# this test runs it would also hold a concurrent test's merge of patch parts; the last case also
# enables mt_merge_task_pause_in_prepare_of_patch_parts, which does the same
# no-shared-merge-tree: the ENGINE = MergeTree DDL is rewritten to SharedMergeTree, which uses
# neither MergePlainMergeTreeTask, so the failpoint never fires, nor the merge predicate under test

# A merge that applies patch parts takes the data version of its result from those patches, so while
# that merge runs the version is on no active part. The merge predicate of plain MergeTree used to
# collect versions from the active parts only, so it allowed a merge of patch parts across that
# version; the merge then committed its result at exactly that version, leaving a patch that spans
# the data version of a live part, so assertNoPatchesForParts throws for it and DETACH PART, DETACH
# PARTITION, MOVE PARTITION and REPLACE PARTITION ... FROM all abort with
# "Found patch part ... that intersects mutation with version ...".
# The sibling test 03100_lwu_36 covers the other source of such a version, a running mutate task,
# which instead fails when that task builds its mutations snapshot at its own version.
# Related: https://github.com/ClickHouse/ClickHouse/issues/116047

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

set -e

FAILPOINT="mt_merge_task_pause_in_prepare_with_patches"
PATCH_MERGE_FAILPOINT="mt_merge_task_pause_in_prepare_of_patch_parts"

function cleanup()
{
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT $FAILPOINT" 2>/dev/null ||:
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT $PATCH_MERGE_FAILPOINT" 2>/dev/null ||:
}
trap cleanup EXIT

function patch_partition_id()
{
    $CLICKHOUSE_CLIENT --query "
        SELECT DISTINCT partition_id FROM system.parts
        WHERE database = currentDatabase() AND table = 't_lwu_merge_span'
          AND active AND startsWith(partition_id, 'patch-')"
}

function count_patch_parts()
{
    $CLICKHOUSE_CLIENT --query "
        SELECT count(), max(level) FROM system.parts
        WHERE database = currentDatabase() AND table = 't_lwu_merge_span'
          AND active AND startsWith(partition_id, 'patch-')"
}

function count_running_merges()
{
    $CLICKHOUSE_CLIENT --query "
        SELECT count() FROM system.merges
        WHERE database = currentDatabase() AND table = 't_lwu_merge_span' AND NOT is_mutation"
}

function create_table()
{
    $CLICKHOUSE_CLIENT --query "
        DROP TABLE IF EXISTS t_lwu_merge_span SYNC;

        CREATE TABLE t_lwu_merge_span (id UInt64, c1 UInt64, c2 UInt64)
        ENGINE = MergeTree ORDER BY id
        SETTINGS
            enable_block_number_column = 1,
            enable_block_offset_column = 1,
            -- The merge below has to apply the patch part, that is what raises its result version.
            apply_patches_on_merge = 1,
            -- Only the explicit OPTIMIZE statements below may merge anything.
            max_bytes_to_merge_at_max_space_in_pool = 1,
            -- A refused OPTIMIZE FINAL waits for the paused merge; keep that wait short.
            lock_acquire_timeout_for_background_operations = ${1:-1};

        INSERT INTO t_lwu_merge_span SELECT number, number, number FROM numbers(10);"
}

# Both arms end with a part whose data version is above both patches, so that the version appended by
# the predicate is not the largest one collected for the partition and the order it restores matters.
# The part has to come after both patches: a data version inside their span is refused by the
# pre-existing check for the versions of the visible parts instead.
function insert_part_above_patches()
{
    $CLICKHOUSE_CLIENT --query "INSERT INTO t_lwu_merge_span SELECT number, number, number FROM numbers(10, 10)"
}

echo "-- control: nothing between the two patches, so they do merge"
create_table

$CLICKHOUSE_CLIENT --query "
    SET enable_lightweight_update = 1;
    UPDATE t_lwu_merge_span SET c1 = 100 WHERE id = 1;
    UPDATE t_lwu_merge_span SET c1 = 300 WHERE id = 3;"

insert_part_above_patches

count_running_merges
count_patch_parts
$CLICKHOUSE_CLIENT --query "
    OPTIMIZE TABLE t_lwu_merge_span PARTITION ID '$(patch_partition_id)' FINAL
    SETTINGS optimize_throw_if_noop = 0"
count_patch_parts

echo "-- a merge that applies the first patch keeps the two patches apart"
create_table

$CLICKHOUSE_CLIENT --query "
    SET enable_lightweight_update = 1;
    UPDATE t_lwu_merge_span SET c1 = 100 WHERE id = 1;

    SYSTEM ENABLE FAILPOINT $FAILPOINT;"

# Applies the patch above, so the result part takes that patch's data version, and blocks in
# MergePlainMergeTreeTask::prepare before committing it. In the background because
# StorageMergeTree::merge runs the merge inline, so the statement returns only once it is released.
$CLICKHOUSE_CLIENT --query "OPTIMIZE TABLE t_lwu_merge_span PARTITION ID 'all' FINAL SETTINGS optimize_throw_if_noop = 1" &
optimize_pid=$!

# Wait for THIS table's merge to reach the merge list, then for a thread to actually park at the
# failpoint. Both are observed states rather than a sleep, and once the merge is in the list it
# cannot commit, because it has to pass the failpoint first.
merge_started=0
for _ in {1..600}; do
    [[ "$(count_running_merges)" == "1" ]] && { merge_started=1; break; }
    sleep 0.1
done

if [[ "$merge_started" != "1" ]]; then
    echo "no merge of t_lwu_merge_span appeared in system.merges" >&2
    exit 1
fi

$CLICKHOUSE_CLIENT --query "SYSTEM WAIT FAILPOINT $FAILPOINT PAUSE"

$CLICKHOUSE_CLIENT --query "
    SET enable_lightweight_update = 1;
    UPDATE t_lwu_merge_span SET c1 = 300 WHERE id = 3;"

insert_part_above_patches

# The state under test: the merge is still in flight, so its result version is on no part yet.
count_running_merges
count_patch_parts
$CLICKHOUSE_CLIENT --query "
    OPTIMIZE TABLE t_lwu_merge_span PARTITION ID '$(patch_partition_id)' FINAL
    SETTINGS optimize_throw_if_noop = 0"
count_patch_parts

$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT $FAILPOINT"
wait $optimize_pid

# The merge committed its result at the first patch's data version, so that patch is applied to the
# result and the second one is not yet. A patch wrongly applied or skipped changes these values; the
# merge decision above, not these rows, is what catches a patch merged across the version.
$CLICKHOUSE_CLIENT --query "
    SELECT id, c1 FROM t_lwu_merge_span WHERE id IN (1, 3) ORDER BY id SETTINGS apply_patch_parts = 1;
    SELECT id, c1 FROM t_lwu_merge_span WHERE id IN (1, 3) ORDER BY id SETTINGS apply_patch_parts = 0;

    DROP TABLE t_lwu_merge_span SYNC;"

function wait_for_running_merges()
{
    local expected="$1"
    while clickhouse_test_time_left; do
        [[ "$(count_running_merges)" == "$expected" ]] && return 0
        sleep 0.1
    done
    exit 1
}

# Returns once the OPTIMIZE with query id $1 has logged $3 times that it waits for the running merges, or its client $2 exited.
function wait_for_optimize_to_wait()
{
    local query_id="$1"
    local client_pid="$2"
    local waits="$3"
    while clickhouse_test_time_left; do
        [[ $($CLICKHOUSE_CLIENT --query "
            SYSTEM FLUSH LOGS text_log;
            SELECT count() FROM system.text_log
            WHERE event_date >= yesterday() AND event_time >= now() - 600 AND query_id = '$query_id'
                AND message LIKE 'Waiting for currently running merges % to perform OPTIMIZE FINAL'
        ") -ge "$waits" ]] && return 0
        kill -0 "$client_pid" 2>/dev/null || return 0
        sleep 0.1
    done
    exit 1
}

echo "-- a merge assigned while OPTIMIZE FINAL waits for running merges keeps the patches apart"
# The wait releases the merge lock, so the OPTIMIZE has to see the merge assigned meanwhile when it retries.
create_table 30
# Once the regular merge below commits, the patches it applied are unused; keep them for the checks below.
$CLICKHOUSE_CLIENT --query "ALTER TABLE t_lwu_merge_span MODIFY SETTING remove_unused_patch_parts = 0"
RETRY_ID="${CLICKHOUSE_TEST_UNIQUE_NAME}_retry"
RETRY_OUT="${CLICKHOUSE_TMP}/${RETRY_ID}.out"

$CLICKHOUSE_CLIENT --query "
    SET enable_lightweight_update = 1;
    UPDATE t_lwu_merge_span SET c1 = 100 WHERE id = 1;
    UPDATE t_lwu_merge_span SET c1 = 300 WHERE id = 3;

    SYSTEM ENABLE FAILPOINT $PATCH_MERGE_FAILPOINT;"

# Merges the two patches and blocks before writing the result, so both stay tagged as merging.
$CLICKHOUSE_CLIENT --query "
    OPTIMIZE TABLE t_lwu_merge_span PARTITION ID '$(patch_partition_id)' FINAL
    SETTINGS optimize_throw_if_noop = 1" &
patch_merge_pid=$!
wait_for_running_merges 1
$CLICKHOUSE_CLIENT --query "SYSTEM WAIT FAILPOINT $PATCH_MERGE_FAILPOINT PAUSE"

$CLICKHOUSE_CLIENT --query "
    SET enable_lightweight_update = 1;
    UPDATE t_lwu_merge_span SET c1 = 500 WHERE id = 5;"

# Cannot take the two tagged patches, so it waits for the running merges.
$CLICKHOUSE_CLIENT --query_id "$RETRY_ID" --query "
    OPTIMIZE TABLE t_lwu_merge_span PARTITION ID '$(patch_partition_id)' FINAL
    SETTINGS optimize_throw_if_noop = 1" > "$RETRY_OUT" 2>&1 &
retry_pid=$!
wait_for_optimize_to_wait "$RETRY_ID" "$retry_pid" 1

# Assigned during that wait. It applies the three patches, so its result version is between them and the next one.
$CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT $FAILPOINT"
$CLICKHOUSE_CLIENT --query "OPTIMIZE TABLE t_lwu_merge_span PARTITION ID 'all' FINAL SETTINGS optimize_throw_if_noop = 1" &
optimize_pid=$!
wait_for_running_merges 2
$CLICKHOUSE_CLIENT --query "SYSTEM WAIT FAILPOINT $FAILPOINT PAUSE"

$CLICKHOUSE_CLIENT --query "
    SET enable_lightweight_update = 1;
    UPDATE t_lwu_merge_span SET c1 = 700 WHERE id = 7;"

# The finished merge of patches wakes the waiting OPTIMIZE, which must not merge the patches across that version:
# it refuses and waits again while the paused merge still runs, then fails with the same reason once it commits.
$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT $PATCH_MERGE_FAILPOINT"
wait $patch_merge_pid
wait_for_optimize_to_wait "$RETRY_ID" "$retry_pid" 2
$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT $FAILPOINT"
wait $optimize_pid
wait $retry_pid ||:
grep -o -m1 'would span data version' "$RETRY_OUT" ||:
rm -f "$RETRY_OUT"
count_patch_parts

$CLICKHOUSE_CLIENT --query "
    SELECT id, c1 FROM t_lwu_merge_span WHERE id IN (1, 3, 5, 7) ORDER BY id SETTINGS apply_patch_parts = 1;
    SELECT id, c1 FROM t_lwu_merge_span WHERE id IN (1, 3, 5, 7) ORDER BY id SETTINGS apply_patch_parts = 0;

    DROP TABLE t_lwu_merge_span SYNC;"
