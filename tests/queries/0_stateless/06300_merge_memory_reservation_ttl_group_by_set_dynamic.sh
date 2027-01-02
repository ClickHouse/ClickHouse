#!/usr/bin/env bash

# Regression test for the merge memory reservation (CompactionStatistics::estimateNeededMemoryForMerge) of a merge
# that applies a due `TTL ... GROUP BY ... SET` to a `Dynamic` column. The `SET` expression synthesizes a new
# variant (a `Tuple` of 16 elements) whose physical streams no source part stores, while every source part stores
# the column with the merged type. The reservation must not trust the source-substream union: the 16 new tuple
# element streams alone need 16 MiB of compressor buffers (`max_compress_block_size` each).
#
# The reservation is observed as in 06186: a background merge parks on the plain_merge_task_pause_before_prepare
# failpoint after it has reserved its estimate.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Prints the reservation of the TTL merge. Only the wait for the failpoint is under a timeout: under a sanitizer and
# the CI thread fuzzer, a single `clickhouse local` run can take minutes.
function measure()
{
    local data_dir
    data_dir=$(mktemp -d "${CLICKHOUSE_TMP}/06300_merge_memory_reservation_XXXXXX")

    timeout 300 ${CLICKHOUSE_LOCAL} --path "$data_dir" -q "
        CREATE TABLE t (k UInt64, ts DateTime, d Dynamic) ENGINE = MergeTree ORDER BY k
        TTL ts GROUP BY k SET d = CAST(tuple(any(k), any(k), any(k), any(k), any(k), any(k), any(k), any(k),
            any(k), any(k), any(k), any(k), any(k), any(k), any(k), any(k)), 'Dynamic')
        SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, enable_vertical_merge_algorithm = 0,
            min_columns_to_activate_adaptive_write_buffer = 0, max_memory_ratio_to_activate_adaptive_write_buffer = 0,
            enable_block_number_column = 0, enable_block_offset_column = 0, skip_empty_columns_on_insert = 0,
            use_adaptive_write_buffer_for_dynamic_subcolumns = 0;
        SYSTEM STOP MERGES t;
        INSERT INTO t SELECT number, toDateTime('2020-01-01 00:00:00'), CAST(number, 'Dynamic') FROM numbers(2);
        INSERT INTO t SELECT number, toDateTime('2020-01-01 00:00:00'), CAST(number, 'Dynamic') FROM numbers(2, 2);
        SYSTEM ENABLE FAILPOINT plain_merge_task_pause_before_prepare;
        ALTER TABLE t MODIFY SETTING min_age_to_force_merge_seconds = 1, min_age_to_force_merge_on_partition_only = 1;
        SYSTEM START MERGES t;
        SYSTEM WAIT FAILPOINT plain_merge_task_pause_before_prepare PAUSE;
        SELECT value FROM system.metrics WHERE metric = 'MergesMutationsMemoryReservation';
        SYSTEM DISABLE FAILPOINT plain_merge_task_pause_before_prepare;
    " < /dev/null

    rm -rf "$data_dir"
}

# Repeats a measurement until it observes the parked merge, at most three times.
reserved=0
for _ in 1 2 3
do
    reserved=$(measure)
    if [ "${reserved:-0}" -gt 0 ]; then break; fi
done

echo "reserved: $([ "${reserved:-0}" -gt 0 ] && echo 1 || echo 0)"
if [ "${reserved:-0}" -ge 16777216 ]; then
    echo "new tuple element streams reserved: 1"
else
    echo "new tuple element streams reserved: 0 (reserved ${reserved})"
fi
