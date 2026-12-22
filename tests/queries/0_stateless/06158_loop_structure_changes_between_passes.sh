#!/usr/bin/env bash

# `loop` plans its table again on every pass, while its header is fixed when the query is planned.
# A table function infers its structure from the data on every pass, so the source of the data can change it.
# Here the first response of an HTTP server has a string in `x`, and the next ones have an array.
# The chunks of the passes used to go out with the columns of the new types under the header of the old ones.
# Now they are converted to the types of the header.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TEST_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
mkdir -p "$TEST_DIR"

cat > "$TEST_DIR/server.py" <<'EOF'
import os
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from socketserver import TCPServer

lock = threading.Lock()
requests = 0


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        global requests
        with lock:
            requests += 1
            first = requests == 1
        body = b'{"x":"a"}\n' if first else b'{"x":[1,2,3]}\n'
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


class Server(ThreadingHTTPServer):
    daemon_threads = True

    # Without the lookup of the name of the host that HTTPServer does here: on macOS in CI it takes
    # 35 seconds, longer than the test waits for the port.
    def server_bind(self):
        TCPServer.server_bind(self)
        self.server_name, self.server_port = self.server_address[:2]


server = Server(("127.0.0.1", 0), Handler)
port_file = os.path.join(sys.argv[1], "port")
with open(port_file + ".tmp", "w") as f:
    f.write(str(server.server_address[1]))
os.replace(port_file + ".tmp", port_file)
server.serve_forever()
EOF

python3 "$TEST_DIR/server.py" "$TEST_DIR" > "$TEST_DIR/output" 2>&1 &
SERVER_PID=$!

function cleanup()
{
    { kill "$SERVER_PID"; wait "$SERVER_PID"; } 2>/dev/null
    rm -rf "$TEST_DIR"
}

trap cleanup EXIT

for _ in {1..300}; do
    [ -f "$TEST_DIR/port" ] && break
    sleep 0.1
done
if [ ! -f "$TEST_DIR/port" ]; then
    echo "The HTTP server did not start"
    cat "$TEST_DIR/output"
    exit 1
fi
URL="http://127.0.0.1:$(cat "$TEST_DIR/port")/data"

# Whatever the type of `x` in the header is, a string or an array, the text of the values is the same.
$CLICKHOUSE_CLIENT -q "SELECT x FROM loop(url('$URL', JSONEachRow)) LIMIT 3 FORMAT TSV"

# A table that does not change is read as before.
$CLICKHOUSE_CLIENT -q "SELECT sum(number), count() FROM (SELECT number FROM loop(numbers(3)) LIMIT 10)"
