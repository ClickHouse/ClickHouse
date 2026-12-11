#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# ^ the Vortex format is not included in the fast test and MSan builds, and the test reads from MinIO

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The threshold of `ORDER BY ... LIMIT` reaches the scan of a `Vortex` file in an object storage as
# well. The two copies are read one after the other: the threshold that the first one sets skips all
# but the first split of the second.

S3_DIR="${CLICKHOUSE_DATABASE}_06073"
for name in data copy; do
    $CLICKHOUSE_CLIENT -q "
        INSERT INTO FUNCTION s3(s3_conn, filename = '${S3_DIR}/${name}.vortex', format = Vortex)
        SELECT toDateTime('2020-01-01 00:00:00', 'UTC') + number AS t FROM numbers(1000000)
        SETTINGS s3_truncate_on_insert = 1"
done

SETTINGS="query_plan_max_limit_for_top_k_optimization = 0, input_format_vortex_filter_push_down = 1, max_threads = 1, use_query_condition_cache = 0, enable_parallel_replicas = 0"
query_id="${CLICKHOUSE_DATABASE}_vortex_topk_s3_$RANDOM$RANDOM"
for top_k in 1 0; do
    $CLICKHOUSE_CLIENT --query_id="${query_id}_${top_k}" -q "
        SELECT t FROM s3(s3_conn, filename = '${S3_DIR}/{data,copy}.vortex', format = Vortex, structure = 't DateTime(''UTC'')')
        ORDER BY t LIMIT 3
        SETTINGS use_top_k_dynamic_filtering = $top_k, $SETTINGS"
done
$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log"
echo "Scans that compare the threshold, with the filter and without, and whether the second copy is skipped:"
$CLICKHOUSE_CLIENT -q "
    SELECT
        sumIf(ProfileEvents['VortexTopKFilterPushdown'], query_id = '${query_id}_1'),
        sumIf(ProfileEvents['VortexTopKFilterPushdown'], query_id = '${query_id}_0'),
        1.5 * sumIf(ProfileEvents['VortexScanSplits'], query_id = '${query_id}_1') < sumIf(ProfileEvents['VortexScanSplits'], query_id = '${query_id}_0')
    FROM system.query_log
    WHERE event_date >= yesterday() AND query_id LIKE '${query_id}_%' AND type = 'QueryFinish' AND current_database = currentDatabase()"
