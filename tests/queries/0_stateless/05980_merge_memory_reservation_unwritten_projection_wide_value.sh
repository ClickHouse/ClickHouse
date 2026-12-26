#!/usr/bin/env bash
# Regression test for the merge memory reservation (CompactionStatistics::estimateNeededMemoryForMerge): the
# adaptive write buffer of a stream starts at `adaptive_write_buffer_initial_size` rounded up to ONE value of that
# stream's type, so a wide `FixedString` raises only its own stream. A projection with such a column that the merge
# does not write (it is absent from every source part and `materialize_projections_on_merge = 0`) must not raise
# the price of every adaptive stream of the base columns.
#
# The reservation is observed the same way as in 05460_merge_memory_reservation_column_block_size_overrides: a
# background merge is held on the plain_merge_task_pause_before_prepare failpoint after it has reserved its
# estimate, and the MergesMutationsMemoryReservation metric is read while it waits.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

columns=$(seq -s ', ' -f 'c%g UInt64' 0 19)
values=$(seq -s ', ' -f 'number + %g + 1' 0 19)

function reserved_for_merge()
{
    local with_projection="$1"
    local data_dir
    data_dir=$(mktemp -d "${CLICKHOUSE_TMP}/05980_merge_memory_reservation_XXXXXX")

    ${CLICKHOUSE_LOCAL} --path "$data_dir" -q "
        CREATE TABLE t (${columns}) ENGINE = MergeTree ORDER BY c0
        SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
            enable_vertical_merge_algorithm = 0,
            enable_block_number_column = 0, enable_block_offset_column = 0,
            max_compress_block_size = 1048576,
            min_columns_to_activate_adaptive_write_buffer = 1,
            max_memory_ratio_to_activate_adaptive_write_buffer = 0,
            materialize_projections_on_merge = 0;
        INSERT INTO t SELECT ${values} FROM numbers(1000);
        INSERT INTO t SELECT ${values} FROM numbers(1000, 1000);
    " < /dev/null

    if [ "$with_projection" = 1 ]; then
        ${CLICKHOUSE_LOCAL} --path "$data_dir" -q "
            SET allow_suspicious_fixed_string_types = 1;
            ALTER TABLE t ADD PROJECTION p (SELECT c0, toFixedString(toString(c0), 2097152) AS big WHERE c0 >= 0 ORDER BY c0);
        " < /dev/null
    fi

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

baseline=$(reserved_for_merge_with_retries 0)
unused_projection=$(reserved_for_merge_with_retries 1)

echo "$((baseline > 0))"
# Before the fix the unwritten projection raised the reservation more than 18 times.
echo "$((unused_projection > 0 && unused_projection < 2 * baseline))"
