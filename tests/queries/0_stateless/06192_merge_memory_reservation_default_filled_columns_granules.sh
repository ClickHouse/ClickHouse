#!/usr/bin/env bash

# Regression test for the merge memory reservation (CompactionStatistics::estimateNeededMemoryForMerge) of the packed
# accumulators of skip indexes (`packed_skip_index_max_bytes`) and of the output marks, when the merge synthesizes columns:
# columns added by `ALTER TABLE ... ADD COLUMN ... DEFAULT` are missing in the source parts, but the writer computes the
# adaptive granularity (`index_granularity_bytes`) from the output block, including their default values. The merged part
# therefore gets far more granules than the source columns alone suggest, and its skip index data and marks grow with them.
# All merged index files stay below the spill threshold, so they are all held at once.
#
# The reservation is observed as in 06186: a background merge parks on the plain_merge_task_pause_before_prepare
# failpoint after it has reserved its estimate, and the share of the skip indexes is isolated by also measuring the
# same table without them.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

SETTINGS="min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    packed_skip_index_max_bytes = 4194304,
    marks_compression_codec = 'NONE', marks_compress_block_size = 8192,
    default_compression_codec = 'NONE',
    min_compress_block_size = 8192, max_compress_block_size = 8192,
    min_columns_to_activate_adaptive_write_buffer = 0,
    max_memory_ratio_to_activate_adaptive_write_buffer = 0,
    enable_vertical_merge_algorithm = 0,
    enable_block_number_column = 0, enable_block_offset_column = 0"

# Prints the reservation, then (if requested) the size of the merged skip index data and marks.
# The setup runs in the same `clickhouse local` process as the reservation, and the measurements run concurrently:
# under the CI thread fuzzer, a single `clickhouse local` run takes several seconds even when it does almost nothing.
# Only the wait for the failpoint is under a timeout: under a sanitizer and the CI thread fuzzer, a single
# `clickhouse local` run can take minutes.
function measure()
{
    local setup=$1
    local with_index_bytes=$2
    local data_dir
    data_dir=$(mktemp -d "${CLICKHOUSE_TMP}/06192_merge_memory_reservation_XXXXXX")

    local reserved index_bytes=0
    reserved=$(timeout 300 ${CLICKHOUSE_LOCAL} --path "$data_dir" -q "
        ${setup}
        SYSTEM ENABLE FAILPOINT plain_merge_task_pause_before_prepare;
        ALTER TABLE t MODIFY SETTING min_age_to_force_merge_seconds = 1, min_age_to_force_merge_on_partition_only = 1;
        SYSTEM START MERGES t;
        SYSTEM WAIT FAILPOINT plain_merge_task_pause_before_prepare PAUSE;
        SELECT value FROM system.metrics WHERE metric = 'MergesMutationsMemoryReservation';
        SYSTEM DISABLE FAILPOINT plain_merge_task_pause_before_prepare;
    " < /dev/null)

    if [ "$with_index_bytes" = 1 ]; then
        index_bytes=$(${CLICKHOUSE_LOCAL} --path "$data_dir" -q "
            OPTIMIZE TABLE t FINAL;
            SELECT sum(secondary_indices_uncompressed_bytes) + sum(secondary_indices_marks_bytes)
            FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active;
        " < /dev/null)
    fi
    echo "${reserved:-0} ${index_bytes:-0}"

    rm -rf "$data_dir"
}

# Repeats a measurement until it observes the parked merge (and the merged index, if requested), at most three times.
function measure_with_retries()
{
    local setup=$1
    local with_index_bytes=$2
    local result reserved index_bytes

    for _ in 1 2 3
    do
        result=$(measure "$setup" "$with_index_bytes")
        read -r reserved index_bytes <<< "$result"
        if [ "${reserved:-0}" -gt 0 ] && { [ "$with_index_bytes" = 0 ] || [ "${index_bytes:-0}" -gt 0 ]; }; then break; fi
    done
    echo "$result"
}

# Prints whether the merge reserved its estimate, and whether the share of the skip indexes covers the merged index.
function check()
{
    local result_with_indexes=$1
    local result_without_indexes=$2
    local reserved index_bytes reserved_without_indexes

    read -r reserved index_bytes < "$result_with_indexes"
    reserved=${reserved:-0}
    index_bytes=${index_bytes:-0}

    read -r reserved_without_indexes _ < "$result_without_indexes"
    reserved_without_indexes=${reserved_without_indexes:-0}

    echo "$((reserved > 0 && reserved_without_indexes > 0))"
    echo "$((index_bytes > 0 && reserved - reserved_without_indexes > index_bytes))"
}

default_filled_setup()
{
    local indexes=$1
    echo "
        CREATE TABLE t (k UInt64, x UInt64 ${indexes})
        ENGINE = MergeTree ORDER BY k
        SETTINGS index_granularity = 8192, index_granularity_bytes = 1024, ${SETTINGS};
        SYSTEM STOP MERGES t;
        INSERT INTO t SELECT number, 1 FROM numbers(5000);
        INSERT INTO t SELECT number, 1 FROM numbers(5000, 5000);
        ALTER TABLE t
            ADD COLUMN pad0 FixedString(256) DEFAULT '',
            ADD COLUMN pad1 FixedString(256) DEFAULT '',
            ADD COLUMN pad2 FixedString(256) DEFAULT '',
            ADD COLUMN pad3 FixedString(256) DEFAULT '';"
}

minmax_indexes=""
for i in 0 1 2 3
do
    minmax_indexes="${minmax_indexes}, INDEX i${i} x TYPE minmax GRANULARITY 1"
done

results_dir=$(mktemp -d "${CLICKHOUSE_TMP}/06192_merge_memory_reservation_results_XXXXXX")

measure_with_retries "$(default_filled_setup "$minmax_indexes")" 1 > "$results_dir/with_indexes" &
measure_with_retries "$(default_filled_setup "")" 0 > "$results_dir/without_indexes" &
wait

check "$results_dir/with_indexes" "$results_dir/without_indexes"

rm -rf "$results_dir"
