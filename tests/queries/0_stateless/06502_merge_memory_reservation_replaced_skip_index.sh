#!/usr/bin/env bash

# Regression test for the merge memory reservation (CompactionStatistics::estimateNeededMemoryForMerge) of the packed
# accumulators of skip indexes (`packed_skip_index_max_bytes`), when a skip index was dropped and added again under the
# same name with a larger definition. With the pending `DROP INDEX` mutation killed, the source parts keep the files of
# the previous, small `tokenbf_v1` definition, while the merge writes the index of the current definition, whose filter
# is 4096 times larger. The source files must not cap the reservation of the current index. All merged index files stay
# below the spill threshold, so they are all held at once.
#
# The reservation is observed as in 06192: a background merge parks on the plain_merge_task_pause_before_prepare
# failpoint after it has reserved its estimate, and the share of the skip index is isolated by also measuring the same
# table without it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

SETTINGS="min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    index_granularity = 256, index_granularity_bytes = 0,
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
    data_dir=$(mktemp -d "${CLICKHOUSE_TMP}/06502_merge_memory_reservation_XXXXXX")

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

# Prints whether the merge reserved its estimate, and whether the share of the skip index covers the merged index.
function check()
{
    local result_with_index=$1
    local result_without_index=$2
    local reserved index_bytes reserved_without_index

    read -r reserved index_bytes < "$result_with_index"
    reserved=${reserved:-0}
    index_bytes=${index_bytes:-0}

    read -r reserved_without_index _ < "$result_without_index"
    reserved_without_index=${reserved_without_index:-0}

    echo "$((reserved > 0 && reserved_without_index > 0))"
    echo "$((index_bytes > 0 && reserved - reserved_without_index > index_bytes))"
}

# `SYSTEM STOP MERGES` also holds the mutation of `DROP INDEX`, which is killed before it removes the old index files.
replaced_index_setup="
    SET alter_sync = 0, mutations_sync = 0;
    CREATE TABLE t (k UInt64, x String, INDEX i x TYPE tokenbf_v1(64, 2, 0) GRANULARITY 1)
    ENGINE = MergeTree ORDER BY k
    SETTINGS ${SETTINGS};
    SYSTEM STOP MERGES t;
    INSERT INTO t SELECT number, toString(number) FROM numbers(1024);
    INSERT INTO t SELECT number, toString(number) FROM numbers(1024, 1024);
    ALTER TABLE t DROP INDEX i, ADD INDEX i x TYPE tokenbf_v1(262144, 2, 0) GRANULARITY 1;
    KILL MUTATION WHERE database = currentDatabase() AND table = 't' SYNC FORMAT Null;"

no_index_setup="
    CREATE TABLE t (k UInt64, x String)
    ENGINE = MergeTree ORDER BY k
    SETTINGS ${SETTINGS};
    SYSTEM STOP MERGES t;
    INSERT INTO t SELECT number, toString(number) FROM numbers(1024);
    INSERT INTO t SELECT number, toString(number) FROM numbers(1024, 1024);"

results_dir=$(mktemp -d "${CLICKHOUSE_TMP}/06502_merge_memory_reservation_results_XXXXXX")

measure_with_retries "$replaced_index_setup" 1 > "$results_dir/with_index" &
measure_with_retries "$no_index_setup" 0 > "$results_dir/without_index" &
wait

check "$results_dir/with_index" "$results_dir/without_index"

rm -rf "$results_dir"
