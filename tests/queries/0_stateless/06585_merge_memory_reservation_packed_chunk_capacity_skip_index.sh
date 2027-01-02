#!/usr/bin/env bash

# Regression test for the merge memory reservation (CompactionStatistics::estimateNeededMemoryForMerge) of a
# merge into a part in `Packed` storage without a spill budget. `PackedFilesWriter` keeps every file of the part
# in chunks that double up to 64 KiB, and the unused tail of the last chunk stays allocated, so a file holds up
# to twice its bytes. The archive also holds the serialized skip indexes. The reservation used to count only
# the encoded column data and marks.
#
# The reservation (MergesMutationsMemoryReservation) and the archive (PackedPartsBufferedBytes) are read while
# a background merge is held on the merge_task_projection_stage_pause failpoint, after the base columns are written.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

COMMON_SETTINGS="default_compression_codec = 'NONE',
    min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    min_bytes_for_full_part_storage = 1000000000, min_rows_for_full_part_storage = 1000000000,
    max_bytes_to_buffer_for_packed_part = 0, enable_vertical_merge_algorithm = 0,
    max_compress_block_size = 1024, min_compress_block_size = 1024, marks_compress_block_size = 1024, compress_marks = 0,
    ratio_of_defaults_for_sparse_serialization = 1, enable_block_number_column = 0, enable_block_offset_column = 0"

# Prints `1` when the reservation covers the archive, and the archive is not empty.
function check()
{
    local create="$1"
    local insert1="$2"
    local insert2="$3"
    local data_dir
    data_dir=$(mktemp -d "${CLICKHOUSE_TMP}/06585_merge_memory_reservation_packed_chunk_capacity_skip_index_XXXXXX")

    ${CLICKHOUSE_LOCAL} --path "$data_dir" --max_read_buffer_size_local_fs 1024 -q "
        $create;
        SYSTEM STOP MERGES t;
        $insert1;
        $insert2;
    " < /dev/null

    timeout 120 ${CLICKHOUSE_LOCAL} --path "$data_dir" --max_read_buffer_size_local_fs 1024 -q "
        SYSTEM ENABLE FAILPOINT merge_task_projection_stage_pause;
        ALTER TABLE t MODIFY SETTING min_age_to_force_merge_seconds = 1, min_age_to_force_merge_on_partition_only = 1;
        SYSTEM START MERGES t;
        SYSTEM WAIT FAILPOINT merge_task_projection_stage_pause PAUSE;
        SELECT
            (SELECT value FROM system.metrics WHERE metric = 'MergesMutationsMemoryReservation')
                >= (SELECT value FROM system.metrics WHERE metric = 'PackedPartsBufferedBytes')
            AND (SELECT value FROM system.metrics WHERE metric = 'PackedPartsBufferedBytes') > 0;
        SYSTEM DISABLE FAILPOINT merge_task_projection_stage_pause;
    " < /dev/null

    rm -rf "$data_dir"
}

# Files just above 65280 bytes: their last chunk of 64 KiB is almost empty.
columns=""
values=""
for i in $(seq 0 7)
do
    columns+="c$i UInt64 CODEC(NONE), "
    values+="number, "
done
check "CREATE TABLE t (${columns} PROJECTION p (SELECT count())) ENGINE = MergeTree ORDER BY tuple() SETTINGS $COMMON_SETTINGS" \
    "INSERT INTO t SELECT ${values%, } FROM numbers(4050)" \
    "INSERT INTO t SELECT ${values%, } FROM numbers(4050, 4050)"

# A large serialized skip index, kept in the archive as well.
check "CREATE TABLE t (s String, INDEX i s TYPE tokenbf_v1(1048576, 2, 0) GRANULARITY 1, PROJECTION p (SELECT count()))
        ENGINE = MergeTree ORDER BY tuple() SETTINGS $COMMON_SETTINGS, index_granularity = 1, packed_skip_index_max_bytes = 0" \
    "INSERT INTO t SELECT toString(number) FROM numbers(10)" \
    "INSERT INTO t SELECT toString(number) FROM numbers(10, 10)"
