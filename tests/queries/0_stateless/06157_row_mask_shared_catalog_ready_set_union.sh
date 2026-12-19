#!/usr/bin/env bash
# Tags: shared-catalog

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -euo pipefail
CLICKHOUSE_CLIENT="$CLICKHOUSE_CLIENT --enable_parallel_replicas=0 --automatic_parallel_replicas_mode=0"

cleanup()
{
    $CLICKHOUSE_CLIENT --query "DROP TABLE IF EXISTS t_shared_mask_0, t_shared_mask_1" >/dev/null 2>&1 || true
}
trap cleanup EXIT

for mode in 0 1; do
    tbl="t_shared_mask_${mode}"
    $CLICKHOUSE_CLIENT --multiquery <<SQL
DROP TABLE IF EXISTS ${tbl};
CREATE TABLE ${tbl} (k UInt64, s AggregateFunction(sum, Int64))
ENGINE = SharedAggregatingMergeTree() ORDER BY k
SETTINGS storage_policy = 's3_with_keeper', shared_merge_tree_use_blobs_list_for_parts = 1,
    min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_level_for_wide_part = 0,
    min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0, min_level_for_full_part_storage = 0,
    number_of_free_entries_in_pool_to_execute_mutation = 0,
    enable_block_number_column = 0, enable_block_offset_column = 0,
    enable_row_mask_update_coalescing = 0, enable_row_mask_typed_set_union = ${mode};
INSERT INTO ${tbl} SELECT k, sumState(v) FROM values('k UInt64, v Int64', (1, 10), (2, 20), (3, 30), (4, 40)) GROUP BY k;
SYSTEM STOP MERGES ON CLUSTER test_cluster_shared_catalog ${tbl};
ALTER TABLE ${tbl} UPDATE _row_exists = 0 WHERE k IN (SELECT toUInt64(number * 2 + 1) FROM numbers(2)) SETTINGS mutations_sync = 0;
ALTER TABLE ${tbl} UPDATE _row_exists = 0 WHERE k IN (SELECT toUInt64(number + 3) FROM numbers(2)) SETTINGS mutations_sync = 0;
SYSTEM START MERGES ON CLUSTER test_cluster_shared_catalog ${tbl};
SQL
done

deadline=$((SECONDS + 60))
while (( SECONDS < deadline )); do
    $CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS ON CLUSTER test_cluster_shared_catalog part_log" >/dev/null
    ok=$($CLICKHOUSE_CLIENT --query "
        SELECT (SELECT countIf(NOT is_done) = 0 FROM system.mutations WHERE database = currentDatabase() AND table IN ('t_shared_mask_0', 't_shared_mask_1'))
            AND countIf(table = 't_shared_mask_0') > 0 AND countIf(table = 't_shared_mask_1') > 0
        FROM clusterAllReplicas('test_cluster_shared_catalog', system.part_log)
        WHERE database = currentDatabase() AND table IN ('t_shared_mask_0', 't_shared_mask_1') AND event_type = 'MutatePart' AND error = 0")
    [[ "$ok" == 1 ]] && break
    sleep 0.1
done

$CLICKHOUSE_CLIENT --multiquery <<'SQL'
SELECT 'shared_dispatch',
    sumIf(ProfileEvents['RowMaskReadySubquerySetUnionBatches'], table = 't_shared_mask_0') = 0,
    sumIf(ProfileEvents['RowMaskReadySubquerySetUnionBatches'], table = 't_shared_mask_1') > 0
FROM clusterAllReplicas('test_cluster_shared_catalog', system.part_log)
WHERE database = currentDatabase() AND table IN ('t_shared_mask_0', 't_shared_mask_1') AND event_type = 'MutatePart' AND error = 0;

SELECT 'shared_parity',
    (SELECT groupArray((k, v)) FROM (SELECT k, sumMerge(s) AS v FROM t_shared_mask_0 GROUP BY k ORDER BY k))
    = (SELECT groupArray((k, v)) FROM (SELECT k, sumMerge(s) AS v FROM t_shared_mask_1 GROUP BY k ORDER BY k))
    AND (SELECT groupArray((k, v)) FROM (SELECT k, sumMerge(s) AS v FROM t_shared_mask_1 GROUP BY k ORDER BY k)) = [(toUInt64(2), toInt64(20))];

DROP TABLE t_shared_mask_0, t_shared_mask_1;
SQL
