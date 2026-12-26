#!/usr/bin/env bash

# Regression test for the merge memory reservation (CompactionStatistics::estimateNeededMemoryForMerge) of a
# compact output part with `compress_marks = 0`. Unlike a wide stream, `MergeTreeDataPartWriterCompact` creates
# its marks compressor only when the marks are compressed, so an unused `marks_compress_block_size` must not be
# priced: a 64 MiB value must reserve the same as a 64 KiB one.
#
# The reservation is observed as in 05473_merge_memory_reservation_sparse_dense_projection: a background merge
# parks on the plain_merge_task_pause_before_prepare failpoint after it has reserved its estimate, and the
# reserved amount is read from the MergesMutationsMemoryReservation metric.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

function reserved_for_merge()
{
    local marks_compress_block_size="$1"
    local data_dir
    data_dir=$(mktemp -d "${CLICKHOUSE_TMP}/06070_merge_memory_reservation_compact_marks_XXXXXX")

    ${CLICKHOUSE_LOCAL} --path "$data_dir" -q "
        CREATE TABLE t (k UInt64) ENGINE = MergeTree ORDER BY ()
        SETTINGS min_bytes_for_wide_part = 1073741824, min_rows_for_wide_part = 1073741824, min_level_for_wide_part = 100,
                 compress_marks = 0, marks_compress_block_size = ${marks_compress_block_size},
                 enable_block_number_column = 0, enable_block_offset_column = 0,
                 min_columns_to_activate_adaptive_write_buffer = 0,
                 max_memory_ratio_to_activate_adaptive_write_buffer = 0;
        INSERT INTO t SELECT number FROM numbers(10);
        INSERT INTO t SELECT number FROM numbers(10, 10);
    " < /dev/null

    timeout 120 ${CLICKHOUSE_LOCAL} --path "$data_dir" -q "
        SYSTEM ENABLE FAILPOINT plain_merge_task_pause_before_prepare;
        ALTER TABLE t MODIFY SETTING min_age_to_force_merge_seconds = 1, min_age_to_force_merge_on_partition_only = 1;
        SYSTEM WAIT FAILPOINT plain_merge_task_pause_before_prepare PAUSE;
        SELECT value FROM system.metrics WHERE metric = 'MergesMutationsMemoryReservation';
        SYSTEM DISABLE FAILPOINT plain_merge_task_pause_before_prepare;
    " < /dev/null | sort -rn | head -1

    rm -rf "$data_dir"
}

function reserved_for_merge_with_retries()
{
    local result=0
    for _ in 1 2 3
    do
        result=$(reserved_for_merge "$1")
        result=${result:-0}
        if [ "$result" -gt 0 ]; then break; fi
    done
    echo "$result"
}

large=$(reserved_for_merge_with_retries 67108864)
small=$(reserved_for_merge_with_retries 65536)

# The merge was selected and its estimate reserved before it parked on the failpoint.
echo "$((small > 0))"
# Before the fix the unused 64 MiB marks compressor block was reserved (about 30 times as much).
echo "$((large == small))"
