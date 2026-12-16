#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest, no-shared-merge-tree, no-random-detach
# - no-parallel: the test takes every slot that the pool of merges gives to `OPTIMIZE` queries, and toggles
#   the server-global fail point `merge_task_projection_stage_pause`.
# - no-fasttest: a test that runs alone is kept out of the fast test.
# - no-shared-merge-tree: the test is about `OPTIMIZE` of a `MergeTree` table.
# - no-random-detach: the polling queries reattach the tables while the `OPTIMIZE` queries run in background clients,
#   so these fail with `UNKNOWN_TABLE` or lose the merges that hold the slots.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An `OPTIMIZE` query executes its merge itself, but takes a slot of the background pool for it. When the pool has
# no free slot, the query waits, holding neither the parts nor disk space. `system.merges` and `SHOW MERGES` list
# the merge it is going to do, and the `state` column tells that it waits for a slot.

# The number of merges that `OPTIMIZE` queries are allowed to execute at once.
slots=$($CLICKHOUSE_CLIENT --query "
    SELECT least(getServerSetting('background_pool_size'), value)
    FROM system.metrics WHERE metric = 'BackgroundMergesAndMutationsPoolSize'")

$CLICKHOUSE_CLIENT --query "DROP TABLE IF EXISTS t_optimize_waiting_blockers SYNC"
$CLICKHOUSE_CLIENT --query "DROP TABLE IF EXISTS t_optimize_waiting SYNC"

# Background merges do not take the parts of these tables (they are larger than a byte), so the only merges are
# the ones of the `OPTIMIZE` queries below. A merge of the first table stops at its projection, where the fail
# point holds it.
$CLICKHOUSE_CLIENT --query "
    CREATE TABLE t_optimize_waiting_blockers (p UInt16, k UInt64, v UInt64, PROJECTION agg (SELECT p, sum(v) GROUP BY p))
    ENGINE = MergeTree PARTITION BY p ORDER BY k
    SETTINGS max_bytes_to_merge_at_max_space_in_pool = 1, min_age_to_force_merge_seconds = 0"

$CLICKHOUSE_CLIENT --query "
    CREATE TABLE t_optimize_waiting (k UInt64, v UInt64)
    ENGINE = MergeTree ORDER BY k
    SETTINGS max_bytes_to_merge_at_max_space_in_pool = 1, min_age_to_force_merge_seconds = 0"

# One partition for every slot.
$CLICKHOUSE_CLIENT --query "INSERT INTO t_optimize_waiting_blockers SELECT number % $slots, number, number FROM numbers($((slots * 10)))"
$CLICKHOUSE_CLIENT --query "INSERT INTO t_optimize_waiting SELECT number, number FROM numbers(10)"
$CLICKHOUSE_CLIENT --query "INSERT INTO t_optimize_waiting SELECT number, number FROM numbers(10, 10)"

cleanup()
{
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT merge_task_projection_stage_pause" 2>/dev/null
    wait
    $CLICKHOUSE_CLIENT --query "DROP TABLE IF EXISTS t_optimize_waiting_blockers SYNC" 2>/dev/null
    $CLICKHOUSE_CLIENT --query "DROP TABLE IF EXISTS t_optimize_waiting SYNC" 2>/dev/null
}
trap cleanup EXIT

# The merges of all partitions of the first table take all the slots and stay there.
$CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT merge_task_projection_stage_pause"
$CLICKHOUSE_CLIENT --receive_timeout 900 --query "OPTIMIZE TABLE t_optimize_waiting_blockers FINAL" &

held=0
for _ in {1..600}
do
    held=$($CLICKHOUSE_CLIENT --query "
        SELECT count() FROM system.merges
        WHERE database = currentDatabase() AND table = 't_optimize_waiting_blockers' AND current_projection != ''")
    [[ "$held" -ge "$slots" ]] && break
    sleep 0.1
done
[[ "$held" -eq "$slots" ]] && echo "every slot is taken: yes" || echo "every slot is taken: no (slots=$slots, held=$held)"
$CLICKHOUSE_CLIENT --query "
    SELECT 'states of the merges that hold the slots', groupUniqArray(state), min(thread_id) != 0
    FROM system.merges WHERE database = currentDatabase() AND table = 't_optimize_waiting_blockers'"

# This query has nowhere to execute its merge.
$CLICKHOUSE_CLIENT --receive_timeout 900 --query "OPTIMIZE TABLE t_optimize_waiting FINAL" &

for _ in {1..600}
do
    listed=$($CLICKHOUSE_CLIENT --query "
        SELECT count() FROM system.merges WHERE database = currentDatabase() AND table = 't_optimize_waiting'")
    [[ "$listed" -ge 1 ]] && break
    sleep 0.1
done

echo 'system.merges'
$CLICKHOUSE_CLIENT --query "
    SELECT table, source_part_names, result_part_name, is_mutation, state, thread_id, progress, rows_read
    FROM system.merges WHERE database = currentDatabase() AND table = 't_optimize_waiting'"

# The table, `is_mutation` and `state`.
echo 'SHOW MERGES'
$CLICKHOUSE_CLIENT --query "SHOW MERGES LIKE 't_optimize_waiting'" | cut -f 1,6,9

# The query has taken no part: it will select the parts again when it has a slot.
$CLICKHOUSE_CLIENT --query "
    SELECT 'active parts while the query waits', count()
    FROM system.parts WHERE database = currentDatabase() AND table = 't_optimize_waiting' AND active"

$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT merge_task_projection_stage_pause"
wait

# A merge can stay in the list for a moment after its query has returned.
for _ in {1..600}
do
    listed=$($CLICKHOUSE_CLIENT --query "
        SELECT count() FROM system.merges
        WHERE database = currentDatabase() AND table IN ('t_optimize_waiting_blockers', 't_optimize_waiting')")
    [[ "$listed" -eq 0 ]] && break
    sleep 0.1
done
echo "merges after the queries: $listed"
$CLICKHOUSE_CLIENT --query "
    SELECT 'active parts after the queries', groupArray(name)
    FROM system.parts WHERE database = currentDatabase() AND table = 't_optimize_waiting' AND active"
$CLICKHOUSE_CLIENT --query "SELECT 'rows', count(), sum(v) FROM t_optimize_waiting"
