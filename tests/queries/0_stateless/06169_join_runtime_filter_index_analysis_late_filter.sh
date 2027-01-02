#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest, no-random-detach
# no-parallel: the fail points pause the index analysis and the runtime filter merges of every query.
# no-fasttest: required for tests that use fail points.
# no-random-detach: the fail point waiter can reattach `dim` before the background join resolves it, then waits for a pause the failed join never reaches.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A part whose index read result was built before the JOIN runtime filter was ready is pruned by the tasks of the
# part that start once it is: the result is built again for them.
#
# In a distributed plan executed locally, the probe side is read without waiting for the build side. The test holds
# the merge of the filter, so that the probe task builds the index read result of its part without the filter, and
# pauses the probe task before it uses that result. It then lets the filter arrive, waits until the probe task has
# registered it, and lets the probe task go on.

FAILPOINTS=(
    distributed_plan_runtime_filter_merge_pause_before_finalize
    distributed_plan_runtime_filter_pause_after_register
    index_read_result_pause_before_runtime_filters
)

function cleanup()
{
    for failpoint in "${FAILPOINTS[@]}"
    do
        $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $failpoint" 2>/dev/null
    done
    if [[ -n "${query_pid:-}" ]]
    then
        wait "$query_pid" 2>/dev/null
    fi
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT -q "
CREATE TABLE fact (id UInt64, v UInt64) ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 16, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = 0;
CREATE TABLE dim (id UInt64) ENGINE = MergeTree ORDER BY id;
SYSTEM STOP MERGES fact;
INSERT INTO fact SELECT number, number * 2 FROM numbers(8192);
INSERT INTO dim SELECT number * 256 FROM numbers(16);
"

QUERY="SELECT count(), sum(f.v) FROM fact AS f INNER JOIN dim AS d ON f.id = d.id"
# Many small tasks over the one part.
SETTINGS="enable_join_runtime_filters = 1, enable_join_runtime_filters_index_analysis = 1, use_skip_indexes_on_data_read = 1,
    join_runtime_filter_min_probe_rows = 0, query_plan_optimize_join_order_randomize = 0, query_plan_join_swap_table = 0,
    use_query_condition_cache = 0, enable_parallel_replicas = 0, max_threads = 2, max_block_size = 64,
    merge_tree_min_rows_for_concurrent_read = 64, merge_tree_min_bytes_for_concurrent_read = 1,
    allow_prefetched_read_pool_for_local_filesystem = 0, allow_prefetched_read_pool_for_remote_filesystem = 0,
    merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0"
# One probe task, so that the filter it registers is the one that the test waits for.
DISTRIBUTED_SETTINGS="make_distributed_plan = 1, distributed_plan_execute_locally = 1, distributed_plan_join_runtime_filters = 1,
    distributed_plan_max_rows_to_broadcast = 0, distributed_plan_default_reader_bucket_count = 1,
    distributed_plan_default_shuffle_join_bucket_count = 2, max_rows_to_group_by = 0"

# Prints whether no task selected more marks than the part has, whether the runtime filters dropped granules and no
# more than they considered, and how many index read results were built again. A distributed plan has query log entries
# for its tasks, under the initial query id and in the database of the initial query.
function profile_events()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log"
    $CLICKHOUSE_CLIENT -q "
        SELECT
            max(ProfileEvents['SelectedMarks']) <= 512,
            sum(ProfileEvents['RuntimeFilterGranulesDropped']) > 0,
            sum(ProfileEvents['RuntimeFilterGranulesDropped']) <= sum(ProfileEvents['RuntimeFilterGranulesConsidered']),
            sum(ProfileEvents['RuntimeFilterIndexReadResultRebuilds'])
        FROM system.query_log
        WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish' AND initial_query_id = '$1'"
}

echo "reference"
$CLICKHOUSE_CLIENT -q "$QUERY SETTINGS $SETTINGS, enable_join_runtime_filters = 0"

# A local read: the probe side is not read before the build side is done, so the filter is ready from the start. Seal
# gated reading is disabled, because it does not prune the probe side by the filters it waits for at index analysis.
echo "local"
query_id="${CLICKHOUSE_DATABASE}_local"
$CLICKHOUSE_CLIENT --query_id "$query_id" -q "$QUERY SETTINGS $SETTINGS, enable_join_seal_gated_reading = 0"
profile_events "$query_id"

for failpoint in "${FAILPOINTS[@]}"
do
    $CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT $failpoint"
done

echo "distributed plan"
query_id="${CLICKHOUSE_DATABASE}_distributed_plan"
$CLICKHOUSE_CLIENT --query_id "$query_id" -q "$QUERY SETTINGS $SETTINGS, $DISTRIBUTED_SETTINGS" > "$CLICKHOUSE_TMP/$query_id.out" 2>&1 &
query_pid=$!

# Waits until a thread pauses at the fail point, or fails the test.
function wait_for_pause()
{
    if ! timeout 120 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT $1 PAUSE"
    then
        echo "$1 did not pause"
        exit 1
    fi
}

# The probe task has built the index read result of the part without the filter, which is held in its merge.
wait_for_pause index_read_result_pause_before_runtime_filters
wait_for_pause distributed_plan_runtime_filter_merge_pause_before_finalize
$CLICKHOUSE_CLIENT -q "SYSTEM NOTIFY FAILPOINT distributed_plan_runtime_filter_merge_pause_before_finalize"
# The probe task has registered the filter.
wait_for_pause distributed_plan_runtime_filter_pause_after_register
$CLICKHOUSE_CLIENT -q "SYSTEM NOTIFY FAILPOINT distributed_plan_runtime_filter_pause_after_register"
$CLICKHOUSE_CLIENT -q "SYSTEM NOTIFY FAILPOINT index_read_result_pause_before_runtime_filters"

wait "$query_pid"
query_pid=
cat "$CLICKHOUSE_TMP/$query_id.out"
rm -f "$CLICKHOUSE_TMP/$query_id.out"
profile_events "$query_id"
