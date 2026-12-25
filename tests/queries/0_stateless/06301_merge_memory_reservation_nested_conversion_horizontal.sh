#!/usr/bin/env bash

# Regression test for the merge memory reservation (CompactionStatistics::estimateNeededMemoryForMerge) of a merge
# whose source parts store a `Nested` member as a non-array type after `ALTER TABLE ... MODIFY COLUMN` to an array
# (the mutation is killed, so the conversion happens on read). With `share_nested_offsets`,
# `MergeTask::chooseMergeAlgorithm` then always selects the horizontal algorithm, so the reservation must not
# depend on `enable_vertical_merge_algorithm`: all writer streams of the horizontal merge are concurrent.
# `n.x` is the only member of `n`: `ALTER` refuses to turn a member into an array when `n` has other array members.
#
# The reservation is observed as in 06186: a background merge parks on the plain_merge_task_pause_before_prepare
# failpoint after it has reserved its estimate.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

COLUMNS="$(for i in {0..19}; do echo -n ", c$i UInt64"; done)"
VALUES="$(for i in {0..19}; do echo -n ", number"; done)"

# Prints the reservation of the merge with the given value of `enable_vertical_merge_algorithm`. Only the wait for
# the failpoint is under a timeout: under a sanitizer and the CI thread fuzzer, a single `clickhouse local` run can
# take minutes.
function measure()
{
    local vertical=$1
    local data_dir
    data_dir=$(mktemp -d "${CLICKHOUSE_TMP}/06301_merge_memory_reservation_XXXXXX")

    timeout 300 ${CLICKHOUSE_LOCAL} --path "$data_dir" -q "
        CREATE TABLE t (id UInt64, \`n.x\` String ${COLUMNS}) ENGINE = MergeTree ORDER BY id
        SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0,
            share_nested_offsets = 1, skip_empty_columns_on_insert = 0,
            enable_vertical_merge_algorithm = ${vertical}, vertical_merge_algorithm_min_columns_to_activate = 1,
            vertical_merge_algorithm_min_rows_to_activate = 1, vertical_merge_algorithm_min_bytes_to_activate = 0,
            min_columns_to_activate_adaptive_write_buffer = 0, max_memory_ratio_to_activate_adaptive_write_buffer = 0,
            enable_block_number_column = 0, enable_block_offset_column = 0, max_compress_block_size = 1048576;
        SYSTEM STOP MERGES t;
        INSERT INTO t SELECT number, toString([number]) ${VALUES} FROM numbers(1000);
        INSERT INTO t SELECT number, toString([number]) ${VALUES} FROM numbers(1000, 1000);
        ALTER TABLE t MODIFY COLUMN \`n.x\` Array(UInt64) SETTINGS alter_sync = 0, mutations_sync = 0;
        KILL MUTATION WHERE database = currentDatabase() AND table = 't' SYNC FORMAT Null;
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
function measure_with_retries()
{
    local reserved
    for _ in 1 2 3
    do
        reserved=$(measure "$@")
        if [ "${reserved:-0}" -gt 0 ]; then break; fi
    done
    echo "${reserved:-0}"
}

measure_with_retries 0 > "${CLICKHOUSE_TMP}/06301_horizontal" &
measure_with_retries 1 > "${CLICKHOUSE_TMP}/06301_vertical" &
wait

horizontal=$(cat "${CLICKHOUSE_TMP}/06301_horizontal")
vertical=$(cat "${CLICKHOUSE_TMP}/06301_vertical")
rm -f "${CLICKHOUSE_TMP}/06301_horizontal" "${CLICKHOUSE_TMP}/06301_vertical"

echo "horizontal reserved: $([ "${horizontal:-0}" -gt 0 ] && echo 1 || echo 0)"
echo "vertical setting reserved: $([ "${vertical:-0}" -gt 0 ] && echo 1 || echo 0)"
# Both merges execute the horizontal algorithm, so the reservations must be about the same.
if [ "${vertical:-0}" -ge $(( ${horizontal:-0} * 9 / 10 )) ]; then
    echo "forced horizontal merge reserved: 1"
else
    echo "forced horizontal merge reserved: 0 (horizontal ${horizontal}, vertical setting ${vertical})"
fi
