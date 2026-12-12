#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the url table function is not in the fast test build

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The request body of `url` may contain secrets. When the expression in `body` fails analysis, the error message
# must not reveal it: neither to the client, nor in `system.query_log`.
query_id="${CLICKHOUSE_DATABASE}_url_body_analysis_error_${RANDOM}${RANDOM}"

for body in "(SELECT 'body-secret-marker' AS token, missing_column)" "concat('body-secret-marker', missing_column)"; do
    error=$($CLICKHOUSE_CLIENT --query_id "${query_id}" --query "
        SELECT * FROM url('http://127.0.0.1:1/', JSONEachRow, 'body String', body(${body}))" 2>&1)
    echo "$error" | grep -q 'UNKNOWN_IDENTIFIER' && echo "error code ok"
    echo "$error" | grep -q 'body-secret-marker' && echo "secret leaked to the client"
done

$CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS query_log"
$CLICKHOUSE_CLIENT --query "
    SELECT count(), countIf(position(exception, 'body-secret-marker') > 0), countIf(position(query, 'body-secret-marker') > 0)
    FROM system.query_log
    WHERE current_database = currentDatabase() AND query_id = '${query_id}' AND event_date >= yesterday()"
