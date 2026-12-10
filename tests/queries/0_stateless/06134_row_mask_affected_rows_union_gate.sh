#!/usr/bin/env bash
# Tags: no-shared-merge-tree
# `affected_rows` is currently counted only by `MergeTree` and `ReplicatedMergeTree`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -euo pipefail

run_case()
{
    local label=$1
    local count_setting=$2
    local expected_counts=$3
    local expected_union=$4
    local table="row_mask_affected_rows_union_${label}"

    $CLICKHOUSE_CLIENT --multiquery --query "
        DROP TABLE IF EXISTS ${table};

        CREATE TABLE ${table} (k UInt64, payload UInt8)
        ENGINE = AggregatingMergeTree ORDER BY k
        SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
            min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0,
            allow_dimensions_outside_sorting_key = 1,
            enable_block_number_column = 0, enable_block_offset_column = 0,
            number_of_free_entries_in_pool_to_execute_mutation = 0,
            enable_row_mask_update_coalescing = 0,
            enable_row_mask_typed_set_union = 1
            ${count_setting};

        INSERT INTO ${table} VALUES (1, 11), (2, 12), (3, 13), (4, 14);
    "

    local run_start
    run_start=$($CLICKHOUSE_CLIENT --query "SELECT toUnixTimestamp64Micro(now64(6))")
    $CLICKHOUSE_CLIENT --query "
        ALTER TABLE ${table}
            UPDATE _row_exists = 0 WHERE k IN (SELECT toUInt64(arrayJoin(['1', '2']))),
            UPDATE _row_exists = 0 WHERE k IN (SELECT toUInt64(arrayJoin(['2', '3'])))
        SETTINGS mutations_sync = 2
    "

    local mutation_id
    mutation_id=$($CLICKHOUSE_CLIENT --query "
        SELECT any(mutation_id) FROM system.mutations
        WHERE database = currentDatabase() AND table = '${table}'
        HAVING uniqExact(mutation_id) = 1 AND count() = 2 AND uniqExact(command) = 2
            AND min(is_done) = 1 AND countIf(latest_fail_reason != '') = 0
    ")
    if [[ -z "$mutation_id" ]]
    then
        echo "Expected one completed two-command mutation for ${table}" >&2
        return 1
    fi

    $CLICKHOUSE_CLIENT --query "
        SELECT '${label}_counts', arrayMap(x -> x.2, arraySort(groupArray((command, affected_rows)))) = ${expected_counts}
        FROM system.mutations
        WHERE database = currentDatabase() AND table = '${table}'
          AND mutation_id = '${mutation_id}'
    "

    $CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS part_log"
    $CLICKHOUSE_CLIENT --query "
        SELECT '${label}_union', count() = 1 AND countIf(error != 0) = 0
            AND ${expected_union}
        FROM system.part_log
        WHERE event_date >= yesterday() AND event_time >= now() - 600
          AND toUnixTimestamp64Micro(event_time_microseconds) >= ${run_start}
          AND database = currentDatabase() AND table = '${table}'
          AND table_uuid = (SELECT uuid FROM system.tables
                            WHERE database = currentDatabase() AND name = '${table}')
          AND event_type = 'MutatePart' AND has(mutation_ids, '${mutation_id}')
    "

    $CLICKHOUSE_CLIENT --multiquery --query "
        SELECT '${label}_mask', count() = 4 AND countIf(_row_exists = 0) = 3
            AND countIf(_row_exists = 1) = 1 AND sumIf(k, _row_exists = 1) = 4
        FROM ${table}
        SETTINGS apply_deleted_mask = 0, apply_mutations_on_fly = 0;

        DROP TABLE ${table};
    "
}

run_singleton_case()
{
    local table='row_mask_affected_rows_singleton'

    $CLICKHOUSE_CLIENT --multiquery --query "
        DROP TABLE IF EXISTS ${table};

        CREATE TABLE ${table} (tenant UInt64, item_key String, payload UInt8)
        ENGINE = AggregatingMergeTree ORDER BY (tenant, item_key)
        SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
            min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0,
            allow_dimensions_outside_sorting_key = 1,
            number_of_free_entries_in_pool_to_execute_mutation = 0;

        INSERT INTO ${table} VALUES (1, 'a', 11), (1, 'b', 12), (1, 'c', 13);

        ALTER TABLE ${table}
            UPDATE _row_exists = 0 WHERE tenant = 1 AND item_key IN ('a'),
            UPDATE _row_exists = 0 WHERE tenant = 1 AND item_key IN ('b')
        SETTINGS mutations_sync = 2;

        SELECT 'singleton_counts', count() = 2 AND min(is_done) = 1
            AND countIf(latest_fail_reason != '') = 0 AND countIf(affected_rows = 1) = 2
        FROM system.mutations
        WHERE database = currentDatabase() AND table = '${table}';

        SELECT 'singleton_mask', count() = 3
            AND countIf(_row_exists = 0 AND item_key IN ('a', 'b')) = 2
            AND countIf(_row_exists = 1 AND item_key = 'c') = 1
        FROM ${table}
        SETTINGS apply_deleted_mask = 0, apply_mutations_on_fly = 0;

        DROP TABLE ${table};
    "
}

# The first table uses the default `count_affected_rows_in_mutations = 1`.
run_case counted '' '[toUInt64(2), toUInt64(1)]' "sum(ProfileEvents['RowMaskReadySubquerySetUnionBatches']) = 0"
run_case uncounted ', count_affected_rows_in_mutations = 0' '[toUInt64(0), toUInt64(0)]' "sum(ProfileEvents['RowMaskReadySubquerySetUnionBatches']) > 0"
# The default singleton coalescer must preserve both command counters.
run_singleton_case
