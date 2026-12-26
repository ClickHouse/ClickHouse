#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A Hive partition value read through `url` is decoded once from the URI escaping of the request path and once from
# the Hive escaping of the directory name, with either value of `enable_url_encoding`: the directory `p=a%20b` is
# requested as `p=a%2520b` and reads as `a b`, in the schema, as a virtual column, in a filter and for type inference.
# The same holds for a wildcard expanded from the index pages, whose listed paths keep their URI escaping.

DATA_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
for dir in 'p=a%20b' 'p=c%20d' 'n=1e%2B3' 'ts=2024-01-02 10%3A20%3A30'; do
    mkdir -p "${DATA_DIR}/${dir}"
    echo '{"rid":1}' > "${DATA_DIR}/${dir}/data.jsonl"
done

PORT_FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_port"
rm -f "$PORT_FILE"
python3 -u - "$PORT_FILE" "$DATA_DIR" <<'EOF' &
import io
import os
import sys
import urllib.parse
from functools import partial
from http.server import SimpleHTTPRequestHandler
from socketserver import ThreadingTCPServer

class Handler(SimpleHTTPRequestHandler):
    def log_message(self, *args):
        pass

    # The default index page escapes `=` in its links, which the wildcard expansion does not match, and its links are
    # relative, which resolve without one escaping layer under a directory with `%` in its name: absolute links instead.
    def list_directory(self, path):
        base = f"http://{self.headers['Host']}{self.path}"
        links = "".join(
            f'<a href="{base}{urllib.parse.quote(name, safe="=")}{"/" if os.path.isdir(os.path.join(path, name)) else ""}">{name}</a>\n'
            for name in sorted(os.listdir(path)))
        body = links.encode()
        self.send_response(200)
        self.send_header("Content-Type", "text/html")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        return io.BytesIO(body)

# Not `ThreadingHTTPServer`: it looks up the host name of its address, which takes 35 s in the Tart VM of the macOS fast test.
server = ThreadingTCPServer(("127.0.0.1", 0), partial(Handler, directory=sys.argv[2]))
with open(sys.argv[1], "w") as f:
    print(server.server_address[1], file=f)
server.serve_forever()
EOF
SERVER_PID=$!
trap 'kill $SERVER_PID 2>/dev/null; rm -rf "$DATA_DIR"' EXIT

for _ in {1..300}; do [ -s "$PORT_FILE" ] && break; sleep 0.1; done
BASE="http://127.0.0.1:$(cat "$PORT_FILE")"
rm -f "$PORT_FILE"

for enable_url_encoding in 0 1; do
    echo "--- enable_url_encoding = ${enable_url_encoding}"
    # The wildcard reads ask for a range, which the server ignores, and warn about it.
    $CLICKHOUSE_CLIENT --send_logs_level=error --query "
        SET use_hive_partitioning = 1, enable_url_encoding = ${enable_url_encoding}, schema_inference_use_cache_for_url = 0, allow_url_wildcard_from_index_pages = 1;
        SELECT 'schema', p FROM url('${BASE}/p=a%2520b/data.jsonl', JSONEachRow, 'rid UInt64, p String');
        SELECT 'virtual', p FROM url('${BASE}/p=a%2520b/data.jsonl', JSONEachRow, 'rid UInt64');
        SELECT 'filter', p FROM url('${BASE}/{p=a%2520b,p=c%2520d}/data.jsonl', JSONEachRow, 'rid UInt64, p String') WHERE p = 'c d';
        SELECT 'number', n FROM url('${BASE}/n=1e%252B3/data.jsonl', JSONEachRow, 'rid UInt64, n Float64');
        SELECT 'inferred', toTypeName(ts), ts FROM url('${BASE}/ts=2024-01-02%2010%253A20%253A30/data.jsonl', JSONEachRow);
        SELECT 'wildcard schema', p FROM url('${BASE}/p=a%2520b/*.jsonl', JSONEachRow, 'rid UInt64, p String');
        SELECT 'wildcard virtual', p FROM url('${BASE}/p=a%2520b/*.jsonl', JSONEachRow, 'rid UInt64');
        SELECT 'wildcard filter', p FROM url('${BASE}/{p=a%2520b,p=c%2520d}/*.jsonl', JSONEachRow, 'rid UInt64, p String') WHERE p = 'c d';
        SELECT 'wildcard number', n FROM url('${BASE}/n=1e%252B3/*.jsonl', JSONEachRow, 'rid UInt64, n Float64');
        SELECT 'wildcard inferred', toTypeName(ts), ts FROM url('${BASE}/ts=2024-01-02%2010%253A20%253A30/*.jsonl', JSONEachRow);
    "
done
