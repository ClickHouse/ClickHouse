#!/usr/bin/env bash

# Regression test for the merge memory reservation (CompactionStatistics::estimateNeededMemoryForMerge) of the
# members of a `Nested` with `share_nested_offsets` after a metadata-only `ALTER` that extends their `Enum`.
# The source parts then store the members under a different type than the merged metadata, so the members are
# priced by the type-widened branch of countOutputStreams. The physical layout is unchanged, and the writer
# still opens the shared offsets stream `n.size0` once, so the reservation must match the one of the same table
# created with the extended type: it used to charge `n.size0` once per member.
#
# The reservation is read from the MergesMutationsMemoryReservation metric while a background merge is held
# on the plain_merge_task_pause_before_prepare failpoint (see 05218_merge_memory_reservation_nested_shared_offsets).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FIELDS=30

function reserved_for_merge()
{
    local mode="$1"
    local data_dir
    data_dir=$(mktemp -d "${CLICKHOUSE_TMP}/06564_merge_memory_reservation_widened_nested_XXXXXX")

    local enum="Enum8('old' = 1, 'new' = 2)"
    if [ "$mode" = "altered" ]; then enum="Enum8('old' = 1)"; fi

    local fields="" values="" alters=""
    for i in $(seq 1 $FIELDS)
    do
        fields+="${fields:+, }f$i $enum"
        values+="${values:+, }['old']"
        alters+="${alters:+, }MODIFY COLUMN \`n.f$i\` Array(Enum8('old' = 1, 'new' = 2))"
    done

    local setup="
        CREATE TABLE t (k UInt64, n Nested($fields))
        ENGINE = MergeTree ORDER BY k
        SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, share_nested_offsets = 1,
                 min_columns_to_activate_adaptive_write_buffer = 0, max_memory_ratio_to_activate_adaptive_write_buffer = 0,
                 enable_block_number_column = 0, enable_block_offset_column = 0;
        SYSTEM STOP MERGES t;
        INSERT INTO t SELECT number, $values FROM numbers(0, 100);
        INSERT INTO t SELECT number, $values FROM numbers(100, 100);
        INSERT INTO t SELECT number, $values FROM numbers(200, 100);"
    if [ "$mode" = "altered" ]; then setup+="ALTER TABLE t $alters;"; fi

    ${CLICKHOUSE_LOCAL} --path "$data_dir" -q "$setup" < /dev/null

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

control=$(reserved_for_merge_with_retries control)
altered=$(reserved_for_merge_with_retries altered)

echo "$((control > 0))"
# Charging `n.size0` once per member adds a full write buffer for each of them, which is about as much as all
# the data streams together. Allow a small difference for the rest of the estimate.
echo "$((altered * 10 <= control * 11))"
