#!/usr/bin/env bash

# Regression test for the merge memory reservation (CompactionStatistics::estimateNeededMemoryForMerge) of the reader
# buffers after `ALTER TABLE ... DROP COLUMN` of the first column of a `Nested` object with `share_nested_offsets`.
# The per-column sizes of a wide part attribute the shared offsets stream (`n.size0`) to the first sibling only, so
# the old parts still charge it to the dropped `n.a`, and the surviving `n.b` reports no bytes. The merge reads the
# offsets anyway, and the reservation must not drop below the one for the same data without the dropped sibling.
#
# The reservation is observed as in 06186: a background merge parks on the plain_merge_task_pause_before_prepare
# failpoint after it has reserved its estimate. The mutation of the DROP COLUMN is killed, so the parts keep the
# files of `n.a` and the merge is a plain merge of them.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

SETTINGS="min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    share_nested_offsets = 1, skip_empty_columns_on_insert = 0,
    enable_vertical_merge_algorithm = 0,
    min_columns_to_activate_adaptive_write_buffer = 0,
    max_memory_ratio_to_activate_adaptive_write_buffer = 0,
    enable_block_number_column = 0, enable_block_offset_column = 0"

# Prints the reservation of a merge of 16 parts of empty arrays.
# Only the wait for the failpoint is under a timeout: under a sanitizer and the CI thread fuzzer, a single
# `clickhouse local` run can take minutes.
function measure()
{
    local columns=$1
    local values=$2
    local alter=$3
    local data_dir
    data_dir=$(mktemp -d "${CLICKHOUSE_TMP}/06210_merge_memory_reservation_XXXXXX")

    timeout 300 ${CLICKHOUSE_LOCAL} --path "$data_dir" -q "
        CREATE TABLE t (n Nested(${columns})) ENGINE = MergeTree ORDER BY tuple() SETTINGS ${SETTINGS};
        SYSTEM STOP MERGES t;
        $(for _ in {1..16}; do echo "INSERT INTO t SELECT ${values} FROM numbers(65536);"; done)
        ${alter}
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

measure_with_retries 'b UInt64' '[]' '' > "${CLICKHOUSE_TMP}/06210_control" &
measure_with_retries 'a UInt64, b UInt64' '[], []' "
    ALTER TABLE t DROP COLUMN n.a SETTINGS alter_sync = 0;
    KILL MUTATION WHERE database = currentDatabase() AND table = 't' SYNC FORMAT Null;" > "${CLICKHOUSE_TMP}/06210_dropped" &
wait

control=$(cat "${CLICKHOUSE_TMP}/06210_control")
dropped=$(cat "${CLICKHOUSE_TMP}/06210_dropped")
rm -f "${CLICKHOUSE_TMP}/06210_control" "${CLICKHOUSE_TMP}/06210_dropped"

echo "control reserved: $([ "${control:-0}" -gt 0 ] && echo 1 || echo 0)"
echo "dropped reserved: $([ "${dropped:-0}" -gt 0 ] && echo 1 || echo 0)"
# The surviving streams are the same, so the reservations must be about the same, too.
if [ "${dropped:-0}" -ge $(( ${control:-0} * 9 / 10 )) ]; then
    echo "dropped sibling offsets reserved: 1"
else
    echo "dropped sibling offsets reserved: 0 (control ${control}, dropped ${dropped})"
fi
