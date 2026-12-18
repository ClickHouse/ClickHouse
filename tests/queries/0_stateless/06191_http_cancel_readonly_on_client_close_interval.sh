#!/usr/bin/env bash
# Tags: no-darwin
# Tag no-darwin: the "first check" client needs `TCP_CORK`, which Darwin does not have.

# With `cancel_http_readonly_queries_on_client_close = 1`, `HTTPHandler` checks the client connection
# at most once per `interactive_delay`. Check that:
# - the `interactive_delay` from the `SETTINGS` clause of the query is used, not only the one from the URL;
# - a client that disconnects before the first read is noticed on the first check,
#   even if the query has no further reads after it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Waits until the query is finished and prints its duration.
function query_duration_ms()
{
    local query_id=$1
    for _ in {1..600}
    do
        ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" --data-binary "SYSTEM FLUSH LOGS query_log"
        local duration
        duration=$(${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" --data-binary "
            SELECT query_duration_ms FROM system.query_log
            WHERE event_date >= yesterday() AND current_database = currentDatabase() AND query_id = '${query_id}' AND type != 'QueryStart'")
        [[ -n $duration ]] && echo "$duration" && return
        sleep 0.2
    done
}

# The URL sets a one minute interval, the query sets 1 ms. The client disconnects after one second.
query_id_settings="${CLICKHOUSE_DATABASE}_settings_clause"
${CLICKHOUSE_CURL} --max-time 1 -sS -G "${CLICKHOUSE_URL}&query_id=${query_id_settings}&log_queries=1&log_queries_min_query_duration_ms=0&readonly=2&cancel_http_readonly_queries_on_client_close=1&interactive_delay=60000000" \
    --data-urlencode "query=SELECT count() FROM system.numbers SETTINGS interactive_delay = 1000, max_rows_to_read = 0, max_execution_time = 0" 2>&1 | grep -cF 'curl: (28)'
duration=$(query_duration_ms "${query_id_settings}")
[[ -n $duration && $duration -lt 30000 ]] && echo "settings clause: cancelled" || echo "settings clause: cancelled after ${duration} ms"

# The client sends the request and closes its side of the connection in one TCP segment. The query reads its only row
# at the start and then sleeps for three seconds without further reads, so the first check must notice it.
query_id_first="${CLICKHOUSE_DATABASE}_first_check"
python3 - "${CLICKHOUSE_URL}&query_id=${query_id_first}&log_queries=1&log_queries_min_query_duration_ms=0&readonly=2&cancel_http_readonly_queries_on_client_close=1&interactive_delay=100000" <<'EOF'
import socket
import sys
import urllib.parse

url = urllib.parse.urlsplit(sys.argv[1])
params = url.query + '&' + urllib.parse.urlencode({'query': 'SELECT sum(sleep(3)) FROM numbers(1) SETTINGS max_threads = 1'})
with socket.create_connection((url.hostname, url.port)) as sock:
    # Corked, the request waits for the FIN of `shutdown` and both leave in one segment,
    # so the server cannot see the request while the client is still connected.
    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_CORK, 1)
    sock.sendall(f'GET {url.path or "/"}?{params} HTTP/1.1\r\nHost: {url.hostname}\r\nConnection: close\r\n\r\n'.encode())
    sock.shutdown(socket.SHUT_WR)
EOF
duration=$(query_duration_ms "${query_id_first}")
[[ -n $duration && $duration -lt 2500 ]] && echo "first check: cancelled" || echo "first check: cancelled after ${duration} ms"
