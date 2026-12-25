#!/usr/bin/env bash

# Regression test for the merge memory reservation (CompactionStatistics::estimateNeededMemoryForMerge) of a
# `ReplacingMergeTree` merge with a `_part_offset` projection. The merge only drops rows, so
# `MergeTask::prepareProjectionsToMergeAndRebuild` merges the existing projection parts (`can_merge_with_drops`)
# instead of rebuilding the projection. The existing projection parts are `Wide`, so the nested merge writes a
# `Wide` part with one stream per column even after `MODIFY PROJECTION` raised the wide-part thresholds of the
# projection: the reservation must cover those writers, not only a rebuild into `Compact` temporary parts.
#
# The reservation is observed as in 06186: a background merge parks on the plain_merge_task_pause_before_prepare
# failpoint after it has reserved its estimate.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

COLUMNS="$(for i in {0..39}; do echo -n ", c$i UInt64"; done)"
PROJECTED="$(for i in {0..39}; do echo -n "c$i, "; done)"
VALUES="$(for i in {0..39}; do echo -n ", sipHash64(number, $i)"; done)"

data_dir=$(mktemp -d "${CLICKHOUSE_TMP}/06442_merge_memory_reservation_XXXXXX")

# Only the wait for the failpoint is under a timeout: under a sanitizer and the CI thread fuzzer, a single
# `clickhouse local` run can take minutes.
reserved=$(timeout 300 ${CLICKHOUSE_LOCAL} --path "$data_dir" -q "
    CREATE TABLE t (k UInt64, v UInt64 ${COLUMNS},
        PROJECTION p (SELECT ${PROJECTED} _part_offset ORDER BY c0)
        WITH SETTINGS (min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_level_for_wide_part = 0))
    ENGINE = ReplacingMergeTree(v) ORDER BY k
    SETTINGS min_bytes_for_wide_part = 1073741824, min_rows_for_wide_part = 1073741824,
        min_level_for_wide_part = 100, min_bytes_for_full_part_storage = 0,
        enable_vertical_merge_algorithm = 0,
        merge_text_indexes_and_projections_on_delete_only_merges = 1,
        deduplicate_merge_projection_mode = 'rebuild',
        min_columns_to_activate_adaptive_write_buffer = 0,
        max_memory_ratio_to_activate_adaptive_write_buffer = 0,
        enable_block_number_column = 0, enable_block_offset_column = 0,
        merge_max_block_size = 8192, min_compress_block_size = 1048576,
        max_compress_block_size = 1048576, default_compression_codec = 'NONE';
    SYSTEM STOP MERGES t;
    INSERT INTO t SELECT number, 1 ${VALUES} FROM numbers(1000);
    INSERT INTO t SELECT number, 2 ${VALUES} FROM numbers(1000);
    ALTER TABLE t MODIFY PROJECTION p (SELECT ${PROJECTED} _part_offset ORDER BY c0)
        WITH SETTINGS (min_bytes_for_wide_part = 1073741824, min_rows_for_wide_part = 1073741824, min_level_for_wide_part = 100);
    SYSTEM ENABLE FAILPOINT plain_merge_task_pause_before_prepare;
    ALTER TABLE t MODIFY SETTING min_age_to_force_merge_seconds = 1, min_age_to_force_merge_on_partition_only = 1;
    SYSTEM START MERGES t;
    SYSTEM WAIT FAILPOINT plain_merge_task_pause_before_prepare PAUSE;
    SELECT value FROM system.metrics WHERE metric = 'MergesMutationsMemoryReservation';
    SYSTEM DISABLE FAILPOINT plain_merge_task_pause_before_prepare;
" < /dev/null)

rm -rf "$data_dir"

# The forty `Wide` writers of the merged projection part eagerly allocate a compressor block and a file buffer of
# `max_compress_block_size` (1 MiB) each, 80 MiB in total.
if [ "${reserved:-0}" -ge $(( 80 * 1024 * 1024 )) ]; then
    echo "projection merge with drops reserved: 1"
else
    echo "projection merge with drops reserved: 0 (${reserved})"
fi
