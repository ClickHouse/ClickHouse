#!/usr/bin/env bash

# Regression test for the merge memory reservation (CompactionStatistics::estimateNeededMemoryForMerge) of packed
# skip index accumulators (`packed_skip_index_max_bytes`). An accumulator holds everything the merge writes into a
# skip index file until finalize, and the reservation bounds it by the source parts' index files. The merge
# re-encodes the index with the current settings, though: after `marks_compression_codec` changes from `ZSTD` to
# `NONE`, the merged marks files are far larger than the compressed source ones. The reservation must still cover
# the merged marks files, which all stay below the spill threshold and are therefore all held at once.
#
# The reservation is observed as in 05473_merge_memory_reservation_sparse_dense_projection: a background merge
# parks on the plain_merge_task_pause_before_prepare failpoint after it has reserved its estimate, and the
# reserved amount is read from the MergesMutationsMemoryReservation metric. To keep the test small, the share of
# the skip indexes is isolated by also measuring the same table without them.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Prints the reservation, then (if requested) the size of the merged skip index marks files.
# Only the wait for the failpoint is under a timeout. The merge and the size of its result are measured by a separate
# run without a timeout: under a sanitizer and the CI thread fuzzer, a single `clickhouse local` run can take minutes.
function measure()
{
    local indexes=$1
    local with_marks=$2
    local data_dir
    data_dir=$(mktemp -d "${CLICKHOUSE_TMP}/06071_merge_memory_reservation_skip_index_marks_XXXXXX")

    ${CLICKHOUSE_LOCAL} --path "$data_dir" -q "
        CREATE TABLE t (k UInt64, x UInt64 ${indexes})
        ENGINE = MergeTree ORDER BY k
        SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
                 index_granularity = 1, index_granularity_bytes = 0,
                 packed_skip_index_max_bytes = 4194304,
                 marks_compression_codec = 'ZSTD(3)', marks_compress_block_size = 8192,
                 max_compress_block_size = 8192,
                 min_columns_to_activate_adaptive_write_buffer = 0,
                 max_memory_ratio_to_activate_adaptive_write_buffer = 0,
                 enable_vertical_merge_algorithm = 0,
                 enable_block_number_column = 0, enable_block_offset_column = 0;
        SYSTEM STOP MERGES t;
        INSERT INTO t SELECT number, 1 FROM numbers(2000);
        INSERT INTO t SELECT number, 1 FROM numbers(2000, 2000);
        ALTER TABLE t MODIFY SETTING marks_compression_codec = 'NONE';
    " < /dev/null

    local reserved marks_bytes=0
    reserved=$(timeout 300 ${CLICKHOUSE_LOCAL} --path "$data_dir" -q "
        SYSTEM ENABLE FAILPOINT plain_merge_task_pause_before_prepare;
        ALTER TABLE t MODIFY SETTING min_age_to_force_merge_seconds = 1, min_age_to_force_merge_on_partition_only = 1;
        SYSTEM START MERGES t;
        SYSTEM WAIT FAILPOINT plain_merge_task_pause_before_prepare PAUSE;
        SELECT value FROM system.metrics WHERE metric = 'MergesMutationsMemoryReservation';
        SYSTEM DISABLE FAILPOINT plain_merge_task_pause_before_prepare;
    " < /dev/null)

    if [ "$with_marks" = 1 ]; then
        marks_bytes=$(${CLICKHOUSE_LOCAL} --path "$data_dir" -q "
            OPTIMIZE TABLE t FINAL;
            SELECT sum(secondary_indices_marks_bytes) FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active;
        " < /dev/null)
    fi
    echo "${reserved:-0} ${marks_bytes:-0}"

    rm -rf "$data_dir"
}

indexes=""
for i in 0 1 2 3
do
    indexes="${indexes}, INDEX i${i} x TYPE minmax GRANULARITY 1"
done

result=""
for _ in 1 2 3
do
    result=$(measure "$indexes" 1)
    read -r reserved marks_bytes <<< "$result"
    if [ "${reserved:-0}" -gt 0 ] && [ "${marks_bytes:-0}" -gt 0 ]; then break; fi
done
read -r reserved marks_bytes <<< "$result"
reserved=${reserved:-0}
marks_bytes=${marks_bytes:-0}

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
# The merged marks files are held in the accumulators at once. Before the fix the share of the skip indexes in the
# reservation was smaller than them, because the accumulators were bounded by the ZSTD-compressed source marks.
echo "$((marks_bytes > 0 && reserved - reserved_without_indexes > marks_bytes))"
