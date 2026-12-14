#!/usr/bin/env bash

# Regression test for the merge memory reservation (CompactionStatistics::estimateNeededMemoryForMerge) of the packed
# accumulators of skip indexes (`packed_skip_index_max_bytes`), when the source index files do not bound the merged index
# (see also 06169_merge_memory_reservation_regrouped_index_values):
# - `bloom_filter`: a granule's filter is sized by its number of distinct values. Every source part has one distinct value
#   per column, while the merge interleaves the keys of all parts, so every merged granule gets 64 distinct values.
# - Parts attached by `ATTACH PARTITION FROM` a table with `index_granularity = 8192` into a table with
#   `index_granularity = 1`: the merge writes one granule per row instead of one per part, so even a `minmax` index over
#   a fixed-size type gets thousands of times more data and marks than the source parts.
# All merged index files stay below the spill threshold, so they are all held at once.
#
# The reservation is observed as in 06168: a background merge parks on the plain_merge_task_pause_before_prepare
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
# Only the wait for the failpoint is under a timeout: under a sanitizer and the CI thread fuzzer, a single
# `clickhouse local` run can take minutes.
function measure()
{
    local setup=$1
    local with_index_bytes=$2
    local data_dir
    data_dir=$(mktemp -d "${CLICKHOUSE_TMP}/06186_merge_memory_reservation_XXXXXX")

    ${CLICKHOUSE_LOCAL} --path "$data_dir" -q "$setup" < /dev/null

    local reserved index_bytes=0
    reserved=$(timeout 300 ${CLICKHOUSE_LOCAL} --path "$data_dir" -q "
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

# Prints whether the merge reserved its estimate, and whether the share of the skip indexes covers the merged index.
function check()
{
    local setup_with_indexes=$1
    local setup_without_indexes=$2
    local result reserved index_bytes reserved_without_indexes

    result=""
    for _ in 1 2 3
    do
        result=$(measure "$setup_with_indexes" 1)
        read -r reserved index_bytes <<< "$result"
        if [ "${reserved:-0}" -gt 0 ] && [ "${index_bytes:-0}" -gt 0 ]; then break; fi
    done
    read -r reserved index_bytes <<< "$result"
    reserved=${reserved:-0}
    index_bytes=${index_bytes:-0}

    result=""
    for _ in 1 2 3
    do
        result=$(measure "$setup_without_indexes" 0)
        read -r reserved_without_indexes _ <<< "$result"
        if [ "${reserved_without_indexes:-0}" -gt 0 ]; then break; fi
    done
    read -r reserved_without_indexes _ <<< "$result"
    reserved_without_indexes=${reserved_without_indexes:-0}

    echo "$((reserved > 0 && reserved_without_indexes > 0))"
    echo "$((index_bytes > 0 && reserved - reserved_without_indexes > index_bytes))"
}

bloom_filter_setup()
{
    local index=$1
    echo "
        CREATE TABLE t (k UInt64, x UInt64 ${index})
        ENGINE = MergeTree ORDER BY k
        SETTINGS index_granularity = 1024, index_granularity_bytes = 0, ${SETTINGS};
        SYSTEM STOP MERGES t;
        INSERT INTO t SELECT number % 1024, intDiv(number, 1024) FROM numbers(65536)
        SETTINGS max_block_size = 1024, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0;"
}

granularity_setup()
{
    local indexes=$1
    echo "
        CREATE TABLE src (k UInt64, x UInt64 ${indexes})
        ENGINE = MergeTree ORDER BY k
        SETTINGS index_granularity = 8192, index_granularity_bytes = 1048576, ${SETTINGS};
        CREATE TABLE t (k UInt64, x UInt64 ${indexes})
        ENGINE = MergeTree ORDER BY k
        SETTINGS index_granularity = 1, index_granularity_bytes = 1048576, ${SETTINGS};
        SYSTEM STOP MERGES src;
        SYSTEM STOP MERGES t;
        INSERT INTO src SELECT number, 1 FROM numbers(2000);
        INSERT INTO src SELECT number, 1 FROM numbers(2000, 2000);
        ALTER TABLE t ATTACH PARTITION tuple() FROM src;
        DROP TABLE src;"
}

bloom_filter_expressions="x"
for i in $(seq 1 63)
do
    bloom_filter_expressions="${bloom_filter_expressions}, x + ${i}"
done
check "$(bloom_filter_setup ", INDEX i (${bloom_filter_expressions}) TYPE bloom_filter(0.0001) GRANULARITY 1")" "$(bloom_filter_setup "")"

minmax_indexes=""
for i in 0 1 2 3
do
    minmax_indexes="${minmax_indexes}, INDEX i${i} x TYPE minmax GRANULARITY 1"
done
check "$(granularity_setup "$minmax_indexes")" "$(granularity_setup "")"
