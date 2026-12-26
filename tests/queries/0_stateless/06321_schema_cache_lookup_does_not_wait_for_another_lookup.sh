#!/usr/bin/env bash
# A schema cache hit for `url` asks the source for the modification time of the data (a HEAD request)
# before it uses the cached schema. Test that a query that looks up another source in the schema cache
# does not wait while that request of another query waits for its source.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PORT_FILE=$(mktemp "./${CLICKHOUSE_DATABASE}.XXXXXX.port")

# A server that, once /arm is requested, does not answer a HEAD request to /data until /release is
# requested, and tells at /held whether such a request has come. It binds to the port 0 and reports
# the port the kernel gave it, so that it cannot collide with anything else running in parallel.
python3 -u -c "
import threading
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
from socketserver import TCPServer

armed = threading.Event()
held = threading.Event()
released = threading.Event()

class Handler(BaseHTTPRequestHandler):
    def respond(self, head):
        body = b'OK'
        if self.path == '/data':
            if head and armed.is_set():
                held.set()
                released.wait()
            body = b'x\nUInt8\n1\n'
        elif self.path == '/other':
            body = b'1,2\n'
        elif self.path == '/arm':
            armed.set()
        elif self.path == '/release':
            released.set()
        elif self.path == '/held':
            body = b'1' if held.is_set() else b'0'
        self.send_response(200)
        self.send_header('Content-Length', str(len(body)))
        # Older than any entry of the schema cache, so that a cached schema stays valid.
        self.send_header('Last-Modified', 'Wed, 21 Oct 2015 07:28:00 GMT')
        self.end_headers()
        if not head:
            self.wfile.write(body)

    def do_HEAD(self):
        self.respond(head=True)

    def do_GET(self):
        self.respond(head=False)

    def log_message(self, *args):
        pass

class Server(ThreadingHTTPServer):
    daemon_threads = True

    # Without the lookup of the name of the host that HTTPServer does here: on macOS in CI it takes
    # 35 seconds, longer than the test waits for the port.
    def server_bind(self):
        TCPServer.server_bind(self)
        self.server_name, self.server_port = self.server_address[:2]

    # A request that was given up while it was held: there is nobody to answer.
    def handle_error(self, request, client_address):
        pass

server = Server(('127.0.0.1', 0), Handler)
with open('$PORT_FILE', 'w') as f:
    f.write(str(server.server_address[1]))
server.serve_forever()
" &
HTTP_PID=$!
trap 'kill $HTTP_PID 2>/dev/null; wait $HTTP_PID 2>/dev/null; rm -f "$PORT_FILE"' EXIT

for _ in {1..300}; do
    [[ -s "$PORT_FILE" ]] && break
    sleep 0.1
done
HTTP_PORT=$(cat "$PORT_FILE")
if [[ -z "$HTTP_PORT" ]]; then
    echo "FAIL: the source did not start"
    exit 1
fi
SOURCE="http://127.0.0.1:$HTTP_PORT"

for _ in {1..300}; do
    curl -sS "$SOURCE/health" -o /dev/null 2>/dev/null && break
    sleep 0.1
done

# The first query puts the schema of /data into the schema cache.
$CLICKHOUSE_CLIENT --schema_inference_use_cache_for_url 1 \
    --query "SELECT * FROM url('$SOURCE/data', 'TSVWithNamesAndTypes')"

# The second query finds the schema in the cache and waits for the modification time of /data.
# It is a DESCRIBE, which reads no data, so the HEAD of the cache lookup is its only request to /data.
curl -sS "$SOURCE/arm" -o /dev/null
QUERY_ID="${CLICKHOUSE_DATABASE}_cache_hit"
$CLICKHOUSE_CLIENT --query_id "$QUERY_ID" --schema_inference_use_cache_for_url 1 --http_make_head_request 1 \
    --describe_compact_output 1 --query "DESCRIBE TABLE url('$SOURCE/data', 'TSVWithNamesAndTypes')" &
QUERY_PID=$!

for _ in {1..600}; do
    [[ $(curl -sS "$SOURCE/held") == 1 ]] && break
    sleep 0.1
done
echo "the query with the cache hit waits for the source: $(curl -sS "$SOURCE/held")"

# Another source: a cache miss.
OTHER_QUERY_ID="${CLICKHOUSE_DATABASE}_other"
if ! timeout 60 $CLICKHOUSE_CLIENT --query_id "$OTHER_QUERY_ID" --schema_inference_use_cache_for_url 1 \
    --query "SELECT * FROM url('$SOURCE/other', 'CSV')"; then
    echo "FAIL: the query waited for the cache lookup of another query"
fi

echo "the query with the cache hit still waits: $(curl -sS "$SOURCE/held") $($CLICKHOUSE_CLIENT --query "SELECT count() FROM system.processes WHERE query_id = '$QUERY_ID'")"

curl -sS "$SOURCE/release" -o /dev/null
wait $QUERY_PID

# The held query used the schema from the cache, and the other query looked up the cache.
$CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS query_log"
echo "the query with the cache hit used the cached schema: $($CLICKHOUSE_CLIENT --query "
    SELECT ProfileEvents['SchemaInferenceCacheSchemaHits'] > 0 FROM system.query_log
    WHERE current_database = currentDatabase() AND query_id = '$QUERY_ID' AND type = 'QueryFinish'")"
echo "the other query looked up the schema cache: $($CLICKHOUSE_CLIENT --query "
    SELECT ProfileEvents['SchemaInferenceCacheHits'] + ProfileEvents['SchemaInferenceCacheMisses'] > 0
    FROM system.query_log
    WHERE current_database = currentDatabase() AND query_id = '$OTHER_QUERY_ID' AND type = 'QueryFinish'")"
