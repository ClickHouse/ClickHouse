#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the url table function is not in the fast test build

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The request body of `url` may contain secrets. The errors of the construction of the body output format and of the
# sources inside the body query (e.g. a nested `url` whose host cannot be resolved) must not reveal it: neither to the
# client, nor in `system.query_log`. The nested source still logs its own URL in warnings (e.g. `DNSResolver`), as it does
# outside of `body`, so the logs sent to the client are limited to errors.
query_id="${CLICKHOUSE_DATABASE}_url_body_error_${RANDOM}${RANDOM}"

function check()
{
    local expected_code=$1
    local query=$2
    local error
    error=$($CLICKHOUSE_CLIENT --query_id "${query_id}" --http_max_tries 1 --send_logs_level error --query "${query}" 2>&1)
    echo "$error" | grep -q "${expected_code}" && echo "error code ok"
    echo "$error" | grep -q 'secret-marker' && echo "secret leaked to the client"
}

check BAD_ARGUMENTS "SELECT * FROM url('http://127.0.0.1:1/', TSV, 'x UInt8',
    body(SELECT CAST('secret-marker', 'Enum8(\\'secret-marker\\' = 1)') FORMAT Npy))"

check DNS_ERROR "DESCRIBE url('http://127.0.0.1:1/', TSV, body(SELECT * FROM url('http://secret-marker.invalid/', TSV)))"

# The body is computed while the request is being sent, so the endpoint has to accept the connection.
check DNS_ERROR "SELECT * FROM url('http://127.0.0.1:${CLICKHOUSE_PORT_HTTP}/', TSV, 'x String',
    body(SELECT * FROM url('http://secret-marker.invalid/', TSV, 'y String')))"

$CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS query_log"
$CLICKHOUSE_CLIENT --query "
    SELECT count() > 0, countIf(position(exception, 'secret-marker') > 0), countIf(position(query, 'secret-marker') > 0)
    FROM system.query_log
    WHERE current_database = currentDatabase() AND query_id = '${query_id}' AND event_date >= yesterday() AND type != 'QueryStart'"
