#!/usr/bin/env bash

# Regression test for the merge memory reservation (CompactionStatistics::estimateNeededMemoryForMerge) of the packed
# accumulators of skip indexes (`packed_skip_index_max_bytes`) whose merged data depends on how the rows are grouped
# into granules, so the source index files do not bound it (see also 06168_merge_memory_reservation_set_index_regrouped):
# - `minmax` over `String`: every source granule has the short extrema 'a' and 'z', while the merge interleaves the
#   duplicate keys of the two parts, so the merged granules get 64 KiB strings as their extrema.
# - `set` over `LowCardinality(String)`: a source part stores the long string once in its dictionary, so the size of the
#   column does not bound the index, which serializes a copy of the string in every merged granule.
# All merged index files stay below the spill threshold, so they are all held at once.
#
# The reservation is observed as in 06168: a background merge parks on the plain_merge_task_pause_before_prepare
# failpoint after it has reserved its estimate, and the share of the skip indexes is isolated by also measuring the
# same table without them.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Prints the reservation, then (if requested) the size of the merged skip index files.
# Only the wait for the failpoint is under a timeout: under a sanitizer and the CI thread fuzzer, a single
# `clickhouse local` run can take minutes.
function measure()
{
    local column_type=$1
    local indexes=$2
    local values=$3
    local with_index_bytes=$4
    local data_dir
    data_dir=$(mktemp -d "${CLICKHOUSE_TMP}/06169_merge_memory_reservation_regrouped_XXXXXX")

    ${CLICKHOUSE_LOCAL} --path "$data_dir" -q "
        CREATE TABLE t (k UInt64, x ${column_type} ${indexes})
        ENGINE = MergeTree ORDER BY k
        SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
                 index_granularity = 8, index_granularity_bytes = 0,
                 packed_skip_index_max_bytes = 4194304,
                 marks_compression_codec = 'NONE', marks_compress_block_size = 8192,
                 default_compression_codec = 'NONE',
                 min_compress_block_size = 8192, max_compress_block_size = 8192,
                 min_columns_to_activate_adaptive_write_buffer = 0,
                 max_memory_ratio_to_activate_adaptive_write_buffer = 0,
                 enable_vertical_merge_algorithm = 0,
                 enable_block_number_column = 0, enable_block_offset_column = 0;
        SYSTEM STOP MERGES t;
        INSERT INTO t ${values};
        INSERT INTO t ${values};
    " < /dev/null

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
            SELECT sum(secondary_indices_uncompressed_bytes) FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active;
        " < /dev/null)
    fi
    echo "${reserved:-0} ${index_bytes:-0}"

    rm -rf "$data_dir"
}

# Prints whether the merge reserved its estimate, and whether the share of the skip indexes covers the merged index data.
function check()
{
    local column_type=$1
    local index_type=$2
    local values=$3
    local indexes="" result reserved index_bytes reserved_without_indexes

    for i in 0 1 2 3
    do
        indexes="${indexes}, INDEX i${i} x TYPE ${index_type} GRANULARITY 1"
    done

    result=""
    for _ in 1 2 3
    do
        result=$(measure "$column_type" "$indexes" "$values" 1)
        read -r reserved index_bytes <<< "$result"
        if [ "${reserved:-0}" -gt 0 ] && [ "${index_bytes:-0}" -gt 0 ]; then break; fi
    done
    read -r reserved index_bytes <<< "$result"
    reserved=${reserved:-0}
    index_bytes=${index_bytes:-0}

    result=""
    for _ in 1 2 3
    do
        result=$(measure "$column_type" "" "$values" 0)
        read -r reserved_without_indexes _ <<< "$result"
        if [ "${reserved_without_indexes:-0}" -gt 0 ]; then break; fi
    done
    read -r reserved_without_indexes _ <<< "$result"
    reserved_without_indexes=${reserved_without_indexes:-0}

    echo "$((reserved > 0 && reserved_without_indexes > 0))"
    echo "$((index_bytes > 0 && reserved - reserved_without_indexes > index_bytes))"
}

check "String" "minmax" \
    "SELECT number, if(number = 0, 'a', if(number = 7, 'z', repeat('m', 65536))) FROM numbers(8)"
check "LowCardinality(String)" "set(4)" \
    "SELECT number, if(number % 4 = 0, repeat('m', 65536), toString(number % 8)) FROM numbers(32)"
