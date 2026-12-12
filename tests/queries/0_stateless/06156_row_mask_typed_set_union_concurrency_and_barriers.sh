#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest, no-replicated-database, no-shared-merge-tree
# Server-wide failpoints pause local mutation tasks and stage set resolution.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -euo pipefail
CLICKHOUSE_CLIENT="$CLICKHOUSE_CLIENT --enable_parallel_replicas=0 --automatic_parallel_replicas_mode=0"

fp_task=mt_mutate_task_pause_after_ttl_mode_selection
fp_stage=mt_mutations_interpreter_pause_after_stage_set_resolution
active_table=

cleanup()
{
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT ${fp_task}" >/dev/null 2>&1 || true
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT ${fp_stage}" >/dev/null 2>&1 || true
    [[ -n "$active_table" ]] && $CLICKHOUSE_CLIENT --query "SYSTEM START MERGES ${active_table}" >/dev/null 2>&1 || true
}
trap cleanup EXIT

run_failpoint_case()
{
    local fp=$1 label=$2 enabled=$3 expected_batches=$4
    local tbl="t_fp_${label}" rhs="t_fp_rhs_${label}"
    active_table=$tbl

    $CLICKHOUSE_CLIENT --multiquery --query "
        DROP TABLE IF EXISTS ${tbl}, ${rhs};
        CREATE TABLE ${rhs} (phase UInt8, k UInt64) ENGINE = Memory;
        INSERT INTO ${rhs} SELECT 1, 0 UNION ALL SELECT 2, 2;
        CREATE TABLE ${tbl} (n UInt8, k UInt64, s AggregateFunction(sum, Int64)) ENGINE = AggregatingMergeTree ORDER BY (k, n)
        SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0,
            number_of_free_entries_in_pool_to_execute_mutation = 0, count_affected_rows_in_mutations = 1,
            enable_row_mask_update_coalescing = 0, enable_row_mask_typed_set_union = ${enabled};
        INSERT INTO ${tbl} SELECT number, number, initializeAggregation('sumState', toInt64((number + 1) * 10)) FROM numbers(8);
        SYSTEM STOP MERGES ${tbl};
        DELETE FROM ${tbl} WHERE k IN (SELECT k FROM ${rhs} WHERE phase = 1) SETTINGS lightweight_delete_mode = 'alter_update', lightweight_deletes_sync = 0;
        DELETE FROM ${tbl} WHERE k IN (SELECT k FROM ${rhs} WHERE phase = 2) SETTINGS lightweight_delete_mode = 'alter_update', lightweight_deletes_sync = 0;"

    $CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT ${fp}"
    $CLICKHOUSE_CLIENT --query "SYSTEM START MERGES ${tbl}"
    timeout --foreground -k 1 60 $CLICKHOUSE_CLIENT --query "SYSTEM WAIT FAILPOINT ${fp} PAUSE"
    $CLICKHOUSE_CLIENT --query "INSERT INTO ${rhs} SELECT 1, 6 UNION ALL SELECT 2, 7"
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT ${fp}"

    local deadline=$((SECONDS + 60))
    while (( SECONDS < deadline )); do
        $CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS part_log" >/dev/null
        local done=$($CLICKHOUSE_CLIENT --query "
            SELECT (SELECT countIf(is_done) = 2 FROM system.mutations WHERE database = currentDatabase() AND table = '${tbl}')
               AND (SELECT count() > 0 FROM system.part_log WHERE database = currentDatabase() AND table = '${tbl}' AND event_type = 'MutatePart' AND error = 0)")
        [[ "$done" == 1 ]] && break
        sleep 0.1
    done

    $CLICKHOUSE_CLIENT --query "
        SELECT '${label}', sum(ProfileEvents['RowMaskReadySubquerySetUnionBatches']) = ${expected_batches}
        FROM system.part_log WHERE database = currentDatabase() AND table = '${tbl}' AND event_type = 'MutatePart' AND error = 0"
    active_table=
}

run_failpoint_case "$fp_task" task_off 0 0
run_failpoint_case "$fp_task" task_on 1 1
run_failpoint_case "$fp_stage" stage_off 0 0
run_failpoint_case "$fp_stage" stage_on 1 1

$CLICKHOUSE_CLIENT --multiquery <<'SQL'
SELECT 'task_parity',
    (SELECT groupArray((k, _row_exists, finalizeAggregation(s))) FROM (SELECT k, _row_exists, s FROM t_fp_task_off ORDER BY k SETTINGS apply_deleted_mask = 0))
    = (SELECT groupArray((k, _row_exists, finalizeAggregation(s))) FROM (SELECT k, _row_exists, s FROM t_fp_task_on ORDER BY k SETTINGS apply_deleted_mask = 0)),
    (SELECT groupArray(affected_rows) FROM system.mutations WHERE database = currentDatabase() AND table = 't_fp_task_off')
    = (SELECT groupArray(affected_rows) FROM system.mutations WHERE database = currentDatabase() AND table = 't_fp_task_on');

SELECT 'stage_parity',
    (SELECT groupArray((k, _row_exists, finalizeAggregation(s))) FROM (SELECT k, _row_exists, s FROM t_fp_stage_off ORDER BY k SETTINGS apply_deleted_mask = 0))
    = (SELECT groupArray((k, _row_exists, finalizeAggregation(s))) FROM (SELECT k, _row_exists, s FROM t_fp_stage_on ORDER BY k SETTINGS apply_deleted_mask = 0));

DROP TABLE IF EXISTS t_barrier;
CREATE TABLE t_barrier (id UInt8, x Int64, spare UInt8) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0,
    enable_row_mask_update_coalescing = 1, enable_row_mask_typed_set_union = 1;
INSERT INTO t_barrier SELECT number + 1, (number + 1) * 10, 0 FROM numbers(4);
ALTER TABLE t_barrier UPDATE _row_exists = 0 WHERE id IN (1), DROP COLUMN spare, UPDATE _row_exists = 0 WHERE id IN (3) SETTINGS mutations_sync = 2;
SELECT 'barrier', groupArray((id, x, _row_exists)) FROM (SELECT id, x, _row_exists FROM t_barrier ORDER BY id SETTINGS apply_deleted_mask = 0);

DROP TABLE t_fp_task_off, t_fp_task_on, t_fp_rhs_task_off, t_fp_rhs_task_on, t_fp_stage_off, t_fp_stage_on, t_fp_rhs_stage_off, t_fp_rhs_stage_on, t_barrier;
SQL
