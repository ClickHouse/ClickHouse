#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: Substrait is not built in fast test

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An Arrow stream without its last 8 bytes, the end-of-stream marker, is what a backend sends when it dies between two batches.
ANSWER=$($CLICKHOUSE_LOCAL --query "SELECT 1 AS k, 2 AS s FORMAT ArrowStream" | base64 -w0)

exec {backend}< <(python3 -u -c "
import base64
from http.server import HTTPServer, BaseHTTPRequestHandler

answer = base64.b64decode('$ANSWER')
cut = answer[:-8]
length = b'Content-Length: %d\r\n' % len(answer)
responses = {
    '/whole': length + b'\r\n' + answer,
    '/shorter_than_content_length': length + b'\r\n' + cut,
    '/chunked_without_last_chunk': b'Transfer-Encoding: chunked\r\n\r\n%x\r\n%s\r\n' % (len(cut), cut),
    '/without_length': b'\r\n' + cut,
}

class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        self.rfile.read(int(self.headers['Content-Length']))
        self.wfile.write(b'HTTP/1.1 200 OK\r\nConnection: close\r\n' + responses[self.path])

server = HTTPServer(('127.0.0.1', 0), Handler)
print(server.server_port)
server.serve_forever()
")
BACKEND_PID=$!
trap 'kill $BACKEND_PID' EXIT
read -r PORT <&"$backend"

BACKEND="${CLICKHOUSE_DATABASE}_backend"
$CLICKHOUSE_CLIENT --query "
    CREATE TABLE t (k Int64, v Int64) ENGINE = File(Parquet);
    INSERT INTO t VALUES (0, 0);
    CREATE NAMED COLLECTION $BACKEND AS url = 'http://127.0.0.1:$PORT';
"

# The test profile sets limits, and a step with a limit is not offloaded.
WITHOUT_LIMITS=(--max_rows_to_read 0 --max_bytes_to_read 0 --max_bytes_to_read_leaf 0 --max_rows_to_group_by 0)

for answer in whole shorter_than_content_length chunked_without_last_chunk without_length
do
    echo "$answer"
    $CLICKHOUSE_CLIENT --query "ALTER NAMED COLLECTION $BACKEND SET url = 'http://127.0.0.1:$PORT/$answer'"
    $CLICKHOUSE_CLIENT "${WITHOUT_LIMITS[@]}" --substrait_backend "$BACKEND" --query "SELECT k, sum(v) AS s FROM t GROUP BY k" 2>&1 \
        | grep -o -m1 -P '^1\t2$|Unexpected EOF|The backend must send its answer with'
done

$CLICKHOUSE_CLIENT --query "DROP NAMED COLLECTION $BACKEND"
