#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# The fast test and MSan builds do not include `Vortex`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

url="http://127.0.0.1:${CLICKHOUSE_PORT_HTTP}/?query=SELECT+number+AS+n+FROM+numbers(10)+FORMAT+Vortex"
query_id="${CLICKHOUSE_DATABASE}_vortex_topk_url_${RANDOM}${RANDOM}_"
settings="use_top_k_dynamic_filtering = 1, query_plan_max_limit_for_top_k_optimization = 0,
    max_threads = 1, use_query_condition_cache = 0, enable_parallel_replicas = 0, send_logs_level = 'none'"

for push_down in 0 1; do
    $CLICKHOUSE_CLIENT --query_id="${query_id}url_${push_down}" -q "
        SELECT n FROM url('$url', Vortex, 'n UInt64') ORDER BY n DESC LIMIT 3
        SETTINGS input_format_vortex_filter_push_down = $push_down, $settings"
done

# The `URL` engine uses the format settings of the table even when the query disables pushdown.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t_06155 (n UInt64) ENGINE = URL('$url', Vortex)
    SETTINGS input_format_vortex_filter_push_down = 1"
$CLICKHOUSE_CLIENT --query_id="${query_id}engine" -q "
    SELECT n FROM t_06155 ORDER BY n DESC LIMIT 3
    SETTINGS input_format_vortex_filter_push_down = 0, $settings"
$CLICKHOUSE_CLIENT -q "DROP TABLE t_06155"

$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log"
$CLICKHOUSE_CLIENT -q "
    SELECT replaceOne(query_id, '$query_id', ''), ProfileEvents['VortexTopKFilterPushdown']
    FROM system.query_log
    WHERE event_date >= yesterday() AND startsWith(query_id, '$query_id')
        AND type = 'QueryFinish' AND current_database = currentDatabase()
    ORDER BY query_id"
