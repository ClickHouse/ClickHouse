#!/usr/bin/env bash
# Regression test for the merge memory reservation (CompactionStatistics::estimateNeededMemoryForMerge) with a
# `Quantized` column that overrides `max_compress_block_size`. The wide writer applies the column-level size only
# to the vector stream of such a column; its array offsets and quantized-code streams use the table-level size,
# so their eager compressor and file buffers are 1 MiB each here, and the reservation must cover them.
#
# The reservation is observed the same way as in 05460_merge_memory_reservation_column_block_size_overrides.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

function reserved_for_merge()
{
    local data_dir
    data_dir=$(mktemp -d "${CLICKHOUSE_TMP}/05981_merge_memory_reservation_XXXXXX")

    ${CLICKHOUSE_LOCAL} --path "$data_dir" -q "
        SET enable_quantized_codec = 1;
        CREATE TABLE t
            (vec Array(Float32) CODEC(Quantized('rabitq', 64)) SETTINGS (max_compress_block_size = 1024))
        ENGINE = MergeTree ORDER BY tuple()
        SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
            max_compress_block_size = 1048576, min_compress_block_size = 1024,
            min_columns_to_activate_adaptive_write_buffer = 0,
            max_memory_ratio_to_activate_adaptive_write_buffer = 0,
            enable_vertical_merge_algorithm = 0,
            enable_block_number_column = 0, enable_block_offset_column = 0;
        INSERT INTO t SELECT arrayMap(i -> toFloat32(sipHash64(number, i) % 100) / 10, range(64)) FROM numbers(2);
        INSERT INTO t SELECT arrayMap(i -> toFloat32(sipHash64(number, i) % 100) / 10, range(64)) FROM numbers(2, 2);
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

result=0
for _ in 1 2 3
do
    result=$(reserved_for_merge)
    result=${result:-0}
    if [ "$result" -gt 0 ]; then break; fi
done

# Two non-vector streams, each with a 1 MiB compressor and a 1 MiB file buffer. Before the fix about 220 KiB.
echo "$((result >= 4194304))"
