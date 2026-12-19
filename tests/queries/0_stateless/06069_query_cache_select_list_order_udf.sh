#!/usr/bin/env bash
# A query that calls a SQL user-defined function keeps the order of its SELECT list in the key of the query result cache: the body
# of the function can produce any number of columns. After the function is dropped, such a query is not served these entries.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

f="${CLICKHOUSE_DATABASE}_06069_untuple"
settings="use_query_cache = 1, query_cache_min_query_runs = 0, query_cache_min_query_duration = 0, query_cache_nondeterministic_function_handling = 'save', enable_writes_to_query_cache = 0, enable_reads_from_query_cache = 0, query_cache_on_disk_cache_name = 'cache_for_query_results'"

$CLICKHOUSE_CLIENT -q "DROP FUNCTION IF EXISTS $f"
$CLICKHOUSE_CLIENT -q "CREATE FUNCTION $f AS (x) -> untuple(x)"
$CLICKHOUSE_CLIENT -q "WITH $f(tuple()) AS x, $f((1, 2)) AS y SELECT x, y SETTINGS $settings, log_comment = 'qcu_1' FORMAT TSVWithNames"
$CLICKHOUSE_CLIENT -q "WITH $f(tuple()) AS x, $f((1, 2)) AS y SELECT y, x SETTINGS $settings, log_comment = 'qcu_2' FORMAT TSVWithNames"
$CLICKHOUSE_CLIENT -q "DROP FUNCTION $f"
$CLICKHOUSE_CLIENT -q "WITH $f(tuple()) AS x, $f((1, 2)) AS y SELECT x, y SETTINGS $settings, log_comment = 'qcu_3' FORMAT TSVWithNames" 2>&1 | grep -o -m1 'UNKNOWN_FUNCTION'
$CLICKHOUSE_CLIENT -q "WITH $f(tuple()) AS x, $f((1, 2)) AS y SELECT y, x SETTINGS $settings, log_comment = 'qcu_4' FORMAT TSVWithNames" 2>&1 | grep -o -m1 'UNKNOWN_FUNCTION'
$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log"
$CLICKHOUSE_CLIENT -q "SELECT log_comment, query_cache_usage FROM system.query_log WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND is_initial_query AND log_comment LIKE 'qcu\\_%' ORDER BY log_comment"
