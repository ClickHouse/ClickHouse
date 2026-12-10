#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -euo pipefail

run_case()
{
    local label=$1
    local enabled=$2
    local shape=$3
    local expected_batches=$4
    local expected_visible_rows=$5
    local expected_sum=$6
    local table="ready_select_${label}"
    local rhs="ready_rhs_${label}"
    local first_predicate

    case "$shape" in
        positive)
            first_predicate="item_key IN (SELECT item_key FROM ${rhs} WHERE phase = 1)"
            ;;
        empty)
            first_predicate="item_key IN (SELECT toUInt64(number) FROM numbers(0))"
            ;;
        notin)
            first_predicate="item_key NOT IN (SELECT item_key FROM ${rhs} WHERE phase = 1)"
            ;;
        *)
            echo "Unknown SELECT shape: ${shape}" >&2
            return 1
            ;;
    esac

    $CLICKHOUSE_CLIENT --multiquery --query "
        DROP TABLE IF EXISTS ${table};
        DROP TABLE IF EXISTS ${rhs};

        CREATE TABLE ${rhs} (phase UInt8, item_key UInt64) ENGINE = Memory;
        INSERT INTO ${rhs} VALUES (1, 0), (1, 2), (1, 2), (2, 2), (2, 4), (2, 4);

        CREATE TABLE ${table}
        (
            n UInt8,
            item_key UInt64,
            s AggregateFunction(sum, Int64)
        )
        ENGINE = AggregatingMergeTree ORDER BY (item_key, n)
        SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
            count_affected_rows_in_mutations = 0,
            min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0,
            number_of_free_entries_in_pool_to_execute_mutation = 0,
            enable_block_number_column = 0, enable_block_offset_column = 0,
            enable_row_mask_update_coalescing = 0,
            max_row_mask_update_coalescing_commands = 4096, max_row_mask_update_coalescing_ast_bytes = 1048576,
            enable_row_mask_typed_set_union = ${enabled};

        INSERT INTO ${table}
        SELECT n, item_key, initializeAggregation('sumState', value)
        FROM values('n UInt8, item_key UInt64, value Int64',
            (0, 0, 10), (1, 1, 20), (2, 2, 30),
            (3, 3, 40), (4, 4, 50), (5, 5, 60));

        ALTER TABLE ${table} UPDATE _row_exists = 0 WHERE n = 5 SETTINGS mutations_sync = 2;
    "

    local run_start
    run_start=$($CLICKHOUSE_CLIENT --query "SELECT toUnixTimestamp64Micro(now64(6))")
    $CLICKHOUSE_CLIENT --multiquery --query "
        SYSTEM STOP MERGES ${table};

        DELETE FROM ${table} WHERE ${first_predicate}
        SETTINGS lightweight_delete_mode = 'alter_update', lightweight_deletes_sync = 0;

        DELETE FROM ${table} WHERE item_key IN
        (
            SELECT DISTINCT item_key FROM ${rhs} WHERE phase = 2 ORDER BY item_key LIMIT 2
        )
        SETTINGS lightweight_delete_mode = 'alter_update', lightweight_deletes_sync = 0;
    "

    local queued_ids
    queued_ids=$($CLICKHOUSE_CLIENT --query "
        SELECT arraySort(groupArray(mutation_id))
        FROM system.mutations
        WHERE database = currentDatabase() AND table = '${table}' AND NOT is_done
        HAVING count() = 2 AND countIf(position(command, '_row_exists') > 0) = 2
    ")
    if [[ -z "$queued_ids" ]]
    then
        echo "Expected two queued row-mask mutations for ${table}" >&2
        return 1
    fi
    $CLICKHOUSE_CLIENT --query "SYSTEM START MERGES ${table}"

    local log_filter="
        FROM system.part_log
        WHERE event_date >= yesterday() AND event_time >= now() - 600
          AND toUnixTimestamp64Micro(event_time_microseconds) >= ${run_start}
          AND database = currentDatabase() AND table = '${table}'
          AND table_uuid = (SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = '${table}')
          AND event_type = 'MutatePart' AND error = 0 AND hasAny(mutation_ids, ${queued_ids})
    "
    local deadline=$((SECONDS + 60))
    local logged=0
    while (( SECONDS < deadline ))
    do
        local remaining=$((deadline - SECONDS))
        (( remaining > 0 )) || break
        logged=$(timeout --foreground -k 1 "$remaining" $CLICKHOUSE_CLIENT --max_execution_time 60 --multiquery --query "
            SYSTEM FLUSH LOGS part_log;
            SELECT arraySort(arrayDistinct(arrayFlatten(groupArray(mutation_ids)))) = ${queued_ids}
            ${log_filter}
        ")
        [[ "$logged" == 1 ]] && break
        sleep 0.1
    done
    if [[ "$logged" != 1 ]]
    then
        echo "Timed out waiting for completed mutations for ${table}" >&2
        return 1
    fi

    $CLICKHOUSE_CLIENT --multiquery --query "
        SELECT '${label}_dispatch', count() = 1 AND arraySort(any(mutation_ids)) = ${queued_ids},
            sum(ProfileEvents['RowMaskReadySubquerySetUnionBatches']) = ${expected_batches},
            sum(ProfileEvents['RowMaskTypedSetUnionPrechecks']) = 0
        ${log_filter};

        SELECT '${label}_mask', n, item_key, _row_exists, finalizeAggregation(s)
        FROM ${table} ORDER BY n
        SETTINGS apply_deleted_mask = 0, apply_mutations_on_fly = 0;

        SELECT '${label}_visible', count() = ${expected_visible_rows}, sumMerge(s) = ${expected_sum}
        FROM ${table}
        SETTINGS apply_deleted_mask = 1, apply_mutations_on_fly = 0;

        DROP TABLE ${table};
        DROP TABLE ${rhs};
    "
}

run_case source_off 0 positive 0 2 60
run_case source_on 1 positive 1 2 60
run_case empty_on 1 empty 0 3 70
run_case notin_on 1 notin 0 1 10
