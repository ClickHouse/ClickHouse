#!/usr/bin/env bash
# A table created `AS` a table function executes the function when the table is used for the first
# time, and for a function like `url` that is a request to a remote source, which may not answer.
# Test that:
# - a distributed query to such a table does not execute the function to answer the request about
#   the status of the table, which the initiator sends while it connects to the replica. It used to,
#   so the connection waited for the remote source, and every other connection asking about the
#   table waited for that one and then repeated the request;
# - a query that looks at every table (`system.parts`, `system.replicas`, `SYSTEM STOP MERGES`) does
#   not wait for the function while another query executes it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PORT_FILE=$(mktemp "./${CLICKHOUSE_DATABASE}.XXXXXX.port")

# A server that does not answer a request to /data until /release is requested, and tells at /held
# whether a request to /data has come. It binds to the port 0 and reports the port the kernel gave
# it, so that it cannot collide with anything else running in parallel.
python3 -u -c "
import threading
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
from socketserver import TCPServer

held = threading.Event()
released = threading.Event()

class Handler(BaseHTTPRequestHandler):
    def respond(self, head):
        body = b'OK'
        if self.path == '/data':
            held.set()
            released.wait()
            body = b'x\nUInt8\n1\n'
        elif self.path == '/release':
            released.set()
        elif self.path == '/held':
            body = b'1' if held.is_set() else b'0'
        self.send_response(200)
        self.send_header('Content-Length', str(len(body)))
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

# With the columns in the query, creating the tables executes neither function. The second table is
# for a distributed query to the first one: `127.0.0.2` is this server, as a replica to connect to.
$CLICKHOUSE_CLIENT --query "
    CREATE TABLE source (x UInt8) AS url('$SOURCE/data', 'TSVWithNamesAndTypes');
    CREATE TABLE distributed (x UInt8) AS remote('127.0.0.2', '$CLICKHOUSE_DATABASE', 'source');
"
echo "requests to the source after the tables are created: $(curl -sS "$SOURCE/held")"

# The query is sent to the replica, where it executes the function and waits for the source.
# - It is sent as a text: to send a plan, the initiator would read the table itself to make the
#   plan, and would execute the function before it connects to the replica.
# - It is sent over a connection also where `127.0.0.2` is an address of an interface of the host
#   (it is an alias of the loopback interface on macOS in CI), which makes the replica a local one.
QUERY_ID="${CLICKHOUSE_DATABASE}_distributed_query"
$CLICKHOUSE_CLIENT --query_id "$QUERY_ID" --enable_parallel_replicas 0 --serialize_query_plan 0 --prefer_localhost_replica 0 \
    --query "SELECT x FROM distributed" &
QUERY_PID=$!

for _ in {1..600}; do
    [[ $(curl -sS "$SOURCE/held") == 1 ]] && break
    sleep 0.1
done
echo "requests to the source after the query is started: $(curl -sS "$SOURCE/held")"

# Who waits for the source: the query on the replica, and not the connection that asks about the
# status of the table before the query is sent.
queries_on_replica()
{
    $CLICKHOUSE_CLIENT --query "SELECT count() FROM system.processes WHERE initial_query_id = '$QUERY_ID' AND NOT is_initial_query"
}

if [[ $(queries_on_replica) == 1 ]]; then
    echo "the query was sent to the replica"

    # Each of these looked at the table under the mutex that is held while the function is executed.
    for query in \
        "SELECT count() FROM system.parts WHERE database = currentDatabase()" \
        "SELECT count() FROM system.replicas WHERE database = currentDatabase()" \
        "SYSTEM STOP MERGES source" \
        "SYSTEM START MERGES source"
    do
        if ! timeout 60 $CLICKHOUSE_CLIENT --query "$query"; then
            echo "FAIL: waited for the table function: $query"
            break
        fi
    done

    echo "queries on the replica that still wait for the source: $(queries_on_replica)"
else
    echo "FAIL: the source was requested before the query was sent to the replica"
fi

curl -sS "$SOURCE/release" -o /dev/null
wait $QUERY_PID

$CLICKHOUSE_CLIENT --query "
    DROP TABLE distributed;
    DROP TABLE source;
"
