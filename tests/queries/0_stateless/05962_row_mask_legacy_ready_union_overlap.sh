#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -euo pipefail

run_case()
{
    local label=$1
    local legacy_setting=$2
    local source_rows=$3
    local table="row_mask_legacy_ready_union_${label}"

    $CLICKHOUSE_CLIENT --multiquery --query "
        DROP TABLE IF EXISTS ${table};

        CREATE TABLE ${table}
        (
            tenant UInt64,
            item_key UInt128,
            payload UInt8
        )
        ENGINE = AggregatingMergeTree ORDER BY (tenant, item_key)
        SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
            count_affected_rows_in_mutations = 0,
            min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0,
            allow_dimensions_outside_sorting_key = 1,
            enable_block_number_column = 0, enable_block_offset_column = 0,
            number_of_free_entries_in_pool_to_execute_mutation = 0,
            enable_row_mask_typed_set_union = 1,
            max_row_mask_typed_set_union_source_rows = ${source_rows}
            ${legacy_setting};

        INSERT INTO ${table} VALUES
            (1, 1, 99),
            (18446744073709551615, 0, 10), (18446744073709551615, 1, 11),
            (18446744073709551615, 2, 12), (18446744073709551615, 3, 13),
            (18446744073709551615, 4, 14), (18446744073709551615, 5, 15),
            (18446744073709551615, 6, 16);
    "

    $CLICKHOUSE_CLIENT --query "
        SELECT '${label}_part', count() = 1 AND any(part_type) = 'Wide'
            AND any(part_storage_type) = 'Full'
        FROM system.parts WHERE database = currentDatabase() AND table = '${table}' AND active
    "

    local run_start
    run_start=$($CLICKHOUSE_CLIENT --query "SELECT toUnixTimestamp64Micro(now64(6))")
    $CLICKHOUSE_CLIENT --query "
        ALTER TABLE ${table}
            UPDATE _row_exists = 0 WHERE tenant = 18446744073709551615
                AND item_key IN (SELECT toUInt128(arrayJoin(['1']))),
            UPDATE _row_exists = 0 WHERE tenant = 18446744073709551615
                AND item_key IN (SELECT toUInt128(arrayJoin(['1']))),
            UPDATE _row_exists = 0 WHERE tenant = 18446744073709551615
                AND item_key IN (SELECT toUInt128(arrayJoin(['3', '4']))),
            UPDATE _row_exists = 0 WHERE tenant = 18446744073709551615
                AND item_key IN (SELECT toUInt128(arrayJoin(['5', '6'])))
        SETTINGS mutations_sync = 2
    "

    local mutation_id
    mutation_id=$($CLICKHOUSE_CLIENT --query "
        SELECT any(mutation_id) FROM system.mutations
        WHERE database = currentDatabase() AND table = '${table}'
        HAVING uniqExact(mutation_id) = 1 AND min(is_done) = 1
            AND countIf(latest_fail_reason != '') = 0
    ")
    if [[ -z "$mutation_id" ]]
    then
        echo "Expected one completed mutation for ${table}" >&2
        return 1
    fi

    $CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS part_log"
    $CLICKHOUSE_CLIENT --query "
        SELECT '${label}_dispatch', count() = 1
            AND countIf(error != 0) = 0
            AND sum(ProfileEvents['RowMaskReadySubquerySetUnionBatches']) = 1
        FROM system.part_log
        WHERE event_date >= yesterday() AND event_time >= now() - 600
          AND toUnixTimestamp64Micro(event_time_microseconds) >= ${run_start}
          AND database = currentDatabase() AND table = '${table}'
          AND table_uuid = (SELECT uuid FROM system.tables
                            WHERE database = currentDatabase() AND name = '${table}')
          AND event_type = 'MutatePart' AND has(mutation_ids, '${mutation_id}')
    "

    $CLICKHOUSE_CLIENT --multiquery --query "
        SELECT '${label}_mask', tenant, item_key, _row_exists, payload
        FROM ${table} ORDER BY tenant, item_key
        SETTINGS apply_deleted_mask = 0, apply_mutations_on_fly = 0;

        SELECT '${label}_visible', tenant, item_key, payload
        FROM ${table} ORDER BY tenant, item_key
        SETTINGS apply_deleted_mask = 1, apply_mutations_on_fly = 0;

        DROP TABLE ${table};
    "
}

run_case legacy_off ', enable_row_mask_update_coalescing = 0' 6
# The CI background profile can disable legacy coalescing via `max_bytes_in_set`.
run_case legacy_default '' 6
