#!/usr/bin/env bash

# Regression test for the merge memory reservation (CompactionStatistics::estimateNeededMemoryForMerge) of the packed
# accumulators of `set` skip indexes (`packed_skip_index_max_bytes`). The reservation of an accumulator is bounded by
# the source parts' index files, but these do not bound a `set` index: every granule of both source parts has 8192
# distinct values, more than `set(4096)` keeps, so it is stored as an eight-byte overflow marker. The merge interleaves
# the duplicate keys of the two parts, so every merged granule has 4096 distinct values and stores the full set. All
# merged index files stay below the spill threshold, so they are all held at once.
#
# The reservation is observed as in 06071_merge_memory_reservation_skip_index_marks_codec_change: a background merge
# parks on the plain_merge_task_pause_before_prepare failpoint after it has reserved its estimate, and the share of
# the skip indexes is isolated by also measuring the same table without them.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Prints the reservation, then (if requested) the size of the merged skip index files.
# Only the wait for the failpoint is under a timeout: under a sanitizer and the CI thread fuzzer, a single
# `clickhouse local` run can take minutes.
function measure()
{
    local indexes=$1
    local with_index_bytes=$2
    local data_dir
    data_dir=$(mktemp -d "${CLICKHOUSE_TMP}/06168_merge_memory_reservation_set_index_XXXXXX")

    ${CLICKHOUSE_LOCAL} --path "$data_dir" -q "
        CREATE TABLE t (k UInt64, x UInt64 ${indexes})
        ENGINE = MergeTree ORDER BY k
        SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
                 index_granularity = 8192, index_granularity_bytes = 0,
                 packed_skip_index_max_bytes = 4194304,
                 marks_compression_codec = 'NONE', marks_compress_block_size = 8192,
                 default_compression_codec = 'NONE', max_compress_block_size = 8192,
                 min_columns_to_activate_adaptive_write_buffer = 0,
                 max_memory_ratio_to_activate_adaptive_write_buffer = 0,
                 enable_vertical_merge_algorithm = 0,
                 enable_block_number_column = 0, enable_block_offset_column = 0;
        SYSTEM STOP MERGES t;
        INSERT INTO t SELECT number, cityHash64(number) FROM numbers(8192);
        INSERT INTO t SELECT number, cityHash64(number) FROM numbers(8192);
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

indexes=""
for i in 0 1 2 3
do
    indexes="${indexes}, INDEX i${i} x TYPE set(4096) GRANULARITY 1"
done

result=""
for _ in 1 2 3
do
    result=$(measure "$indexes" 1)
    read -r reserved index_bytes <<< "$result"
    if [ "${reserved:-0}" -gt 0 ] && [ "${index_bytes:-0}" -gt 0 ]; then break; fi
done
read -r reserved index_bytes <<< "$result"
reserved=${reserved:-0}
index_bytes=${index_bytes:-0}

result=""
for _ in 1 2 3
do
    result=$(measure "" 0)
    read -r reserved_without_indexes _ <<< "$result"
    if [ "${reserved_without_indexes:-0}" -gt 0 ]; then break; fi
done
read -r reserved_without_indexes _ <<< "$result"
reserved_without_indexes=${reserved_without_indexes:-0}

# The merges were selected and their estimates reserved before they parked on the failpoint.
echo "$((reserved > 0 && reserved_without_indexes > 0))"
# The merged index files are held in the accumulators at once. Before the fix the share of the skip indexes in the
# reservation was smaller than them, because the accumulators were bounded by the overflowed source index files.
echo "$((index_bytes > 0 && reserved - reserved_without_indexes > index_bytes))"
