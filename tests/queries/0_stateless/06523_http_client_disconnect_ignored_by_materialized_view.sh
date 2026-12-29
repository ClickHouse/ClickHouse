#!/usr/bin/env bash

# The client disconnects while a materialized view is processed, so the view fails to report its progress over HTTP.
# With `materialized_views_ignore_errors` this must not be taken for an error of the view: the query must fail.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

query_id="${CLICKHOUSE_DATABASE}_insert"

$CLICKHOUSE_CLIENT --query "
    CREATE TABLE src (k UInt64) ENGINE = MergeTree ORDER BY k;
    CREATE TABLE dst (k UInt64) ENGINE = MergeTree ORDER BY k;
"

# The view reads from the server of the script, so a request to it means that the view is being processed.
python3 - "${CLICKHOUSE_URL}" "${query_id}" <<'EOF'
import socket
import struct
import sys
import time
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, HTTPServer


class Handler(BaseHTTPRequestHandler):
    def do_HEAD(self):
        # Resets the connection because of `SO_LINGER`.
        client.close()
        # Progress is sent at most once per 100 ms (`http_headers_progress_interval_ms`).
        time.sleep(0.2)
        self.send_response(200)
        self.send_header('Content-Length', '2')
        self.end_headers()

    def do_GET(self):
        self.do_HEAD()
        self.wfile.write(b'1\n')
        self.server.answered = True

    def log_message(self, *args):
        pass


class Server(HTTPServer):
    timeout = 60
    answered = False

    def handle_timeout(self):
        sys.exit('The view did not request the URL')


clickhouse_url, query_id = sys.argv[1:]
url = urllib.parse.urlsplit(clickhouse_url)

with Server(('127.0.0.1', 0), Handler) as server, socket.create_connection((url.hostname, url.port)) as client:
    view = f'''
        CREATE MATERIALIZED VIEW mv TO dst AS
        SELECT k FROM src CROSS JOIN url('http://127.0.0.1:{server.server_port}/', 'CSV', 'x UInt64')'''
    urllib.request.urlopen(clickhouse_url, data=view.encode(), timeout=60).close()

    params = url.query + '&' + urllib.parse.urlencode({
        'query_id': query_id,
        'materialized_views_ignore_errors': 1,
        'send_progress_in_http_headers': 1,
        'parallel_replicas_for_cluster_engines': 0,
        'max_threads': 1,
        'log_queries': 1,
        'log_queries_min_query_duration_ms': 0,
    })
    query = 'INSERT INTO src SELECT 1'
    client.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack('ii', 1, 0))
    client.sendall(
        f'POST {url.path or "/"}?{params} HTTP/1.1\r\nHost: {url.hostname}\r\nContent-Length: {len(query)}\r\n\r\n{query}'.encode())
    while not server.answered:
        server.handle_request()
EOF

while clickhouse_test_time_left
do
    $CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS query_log"
    result=$($CLICKHOUSE_CLIENT --query "
        SELECT type != 'QueryFinish', errorCodeToName(exception_code) FROM system.query_log
        WHERE event_date >= yesterday() AND current_database = currentDatabase() AND query_id = '${query_id}' AND type != 'QueryStart'") || break
    [[ -n $result ]] && echo "$result" && break
    sleep 0.2
done

$CLICKHOUSE_CLIENT --query "DROP TABLE mv, src, dst"
