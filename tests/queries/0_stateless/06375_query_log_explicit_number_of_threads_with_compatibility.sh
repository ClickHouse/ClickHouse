#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# With an old `compatibility`, `max_parsing_threads` is automatic: `auto(N)`. An explicit `N` is a different value and is logged as such.

automatic=$($CLICKHOUSE_CLIENT --max_parsing_threads auto -q "SELECT value FROM system.settings WHERE name = 'max_parsing_threads'")
threads=$(echo "$automatic" | tr -dc '0-9')

query_id="${CLICKHOUSE_DATABASE}_threads"
$CLICKHOUSE_CLIENT --query_id "${query_id}_auto" -q "SELECT 1 SETTINGS compatibility = '23.8', max_parsing_threads = 'auto' FORMAT Null"
$CLICKHOUSE_CLIENT --query_id "${query_id}_explicit" -q "SELECT 1 SETTINGS compatibility = '23.8', max_parsing_threads = $threads FORMAT Null"

$CLICKHOUSE_CLIENT -q "
SYSTEM FLUSH LOGS query_log;
SELECT replaceOne(query_id, '${query_id}_', '') AS threads, type, Settings['max_parsing_threads'] = if(threads = 'auto', '$automatic', '$threads')
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND query_id IN ('${query_id}_auto', '${query_id}_explicit')
ORDER BY threads, type"
