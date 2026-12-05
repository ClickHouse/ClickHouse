#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the url table function is not in the fast test build

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The request body of `url` may contain secrets. The error messages of `DESCRIBE`, which parses the arguments without
# the analyzer, and of the execution of the body query must not reveal it: neither to the client, nor in `system.query_log`.
query_id="${CLICKHOUSE_DATABASE}_url_body_error_${RANDOM}${RANDOM}"

function check()
{
    local expected_code=$1
    local query=$2
    local error
    error=$($CLICKHOUSE_CLIENT --query_id "${query_id}" --query "${query}" 2>&1)
    echo "$error" | grep -q "${expected_code}" && echo "error code ok"
    echo "$error" | grep -q 'secret-marker' && echo "secret leaked to the client"
}

check UNKNOWN_IDENTIFIER "DESCRIBE url('http://127.0.0.1:1/', JSONEachRow, body(SELECT 'secret-marker' AS token, missing_column))"
check UNKNOWN_IDENTIFIER "DESCRIBE url('http://127.0.0.1:1/', JSONEachRow, body(concat('secret-marker', missing_column)))"

# The body is computed while the request is being sent, so the endpoint has to accept the connection.
check CANNOT_PARSE_TEXT "SELECT * FROM url('http://127.0.0.1:${CLICKHOUSE_PORT_HTTP}/', JSONEachRow, 'x String',
    body(SELECT toUInt64(concat('secret-marker', toString(number))) FROM numbers(1)))"

$CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS query_log"
$CLICKHOUSE_CLIENT --query "
    SELECT count() > 0, countIf(position(exception, 'secret-marker') > 0), countIf(position(query, 'secret-marker') > 0)
    FROM system.query_log
    WHERE current_database = currentDatabase() AND query_id = '${query_id}' AND event_date >= yesterday() AND type != 'QueryStart'"
