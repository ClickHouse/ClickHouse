#!/usr/bin/env bash

# Regression test for the merge memory reservation (CompactionStatistics::estimateNeededMemoryForMerge) of a
# merge into a wide part in `Packed` storage with a small spill budget. `PackedFilesWriter` cannot spill the
# last chunk (up to 64 KiB) of a file that is still being written, so `max_bytes_to_buffer_for_packed_part`
# does not bound the archive of a wide part with many columns: every data and marks file keeps such a chunk.
# The reservation used to take the spill budget as the archive's bound.
#
# The reservation is read from the MergesMutationsMemoryReservation metric while a background merge is held
# on the plain_merge_task_pause_before_prepare failpoint (see 05464_merge_memory_reservation_packed_archive).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

COLUMNS=32

function reserved_for_merge()
{
    local storage_settings="$1"
    local data_dir
    data_dir=$(mktemp -d "${CLICKHOUSE_TMP}/06565_merge_memory_reservation_packed_open_file_chunks_XXXXXX")

    local columns="" values=""
    for i in $(seq 1 $COLUMNS)
    do
        columns+=", c$i UInt64 CODEC(NONE)"
        values+=", number"
    done

    ${CLICKHOUSE_LOCAL} --path "$data_dir" -q "
        CREATE TABLE t (k UInt64 $columns)
        ENGINE = MergeTree ORDER BY k
        SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
                 min_rows_for_full_part_storage = 0, ${storage_settings},
                 enable_vertical_merge_algorithm = 0, ratio_of_defaults_for_sparse_serialization = 1,
                 enable_block_number_column = 0, enable_block_offset_column = 0;
        SYSTEM STOP MERGES t;
        INSERT INTO t SELECT number $values FROM numbers(0, 100000);
        INSERT INTO t SELECT number $values FROM numbers(100000, 100000);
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

full=$(reserved_for_merge_with_retries "min_bytes_for_full_part_storage = 0")
packed_with_spill=$(reserved_for_merge_with_retries "min_bytes_for_full_part_storage = 1000000000, max_bytes_to_buffer_for_packed_part = 1")

echo "$((full > 0))"
# The 33 data files and their 33 marks files each keep up to 64 KiB in the archive regardless of the budget
# (the merge writes 800 KB per column, more than that).
echo "$((packed_with_spill - full >= 2 * (COLUMNS + 1) * 65536))"
