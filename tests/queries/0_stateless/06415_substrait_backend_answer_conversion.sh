#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: Substrait is not built in fast test

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The backend answers with what a real one returns for the queries below.
NULLABLE=$($CLICKHOUSE_LOCAL --query "SELECT CAST(NULL AS Nullable(Int64)) AS k FORMAT ArrowStream" | base64 -w0)
CONSTANT=$($CLICKHOUSE_LOCAL --query "SELECT toInt64(7) AS k, toUInt8(1) AS c FORMAT ArrowStream" | base64 -w0)

exec {backend}< <(python3 -u -c "
import base64
from http.server import HTTPServer, BaseHTTPRequestHandler

answers = {'/nullable': base64.b64decode('$NULLABLE'), '/constant': base64.b64decode('$CONSTANT')}

class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        self.rfile.read(int(self.headers['Content-Length']))
        answer = answers[self.path]
        self.wfile.write(b'HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: %d\r\n\r\n' % len(answer) + answer)

server = HTTPServer(('127.0.0.1', 0), Handler)
print(server.server_port)
server.serve_forever()
")
BACKEND_PID=$!
trap 'kill $BACKEND_PID' EXIT
read -r PORT <&"$backend"

$CLICKHOUSE_CLIENT --query "
    CREATE TABLE t_nullable (k Nullable(Int64)) ENGINE = File(Parquet);
    INSERT INTO t_nullable VALUES (NULL);
    CREATE TABLE t_constant (k Int64) ENGINE = File(Parquet);
    INSERT INTO t_constant VALUES (7);
    CREATE NAMED COLLECTION ${CLICKHOUSE_DATABASE}_nullable AS url = 'http://127.0.0.1:$PORT/nullable';
    CREATE NAMED COLLECTION ${CLICKHOUSE_DATABASE}_constant AS url = 'http://127.0.0.1:$PORT/constant';

    -- The test profile sets limits, and a step with a limit is not offloaded.
    SET max_rows_to_read = 0, max_bytes_to_read = 0, max_bytes_to_read_leaf = 0;

    -- A NULL of the answer stays a NULL when the schema inference of the query makes no column Nullable.
    SELECT k FROM t_nullable SETTINGS schema_inference_make_columns_nullable = 0, substrait_backend = '${CLICKHOUSE_DATABASE}_nullable';

    -- A constant of the query is an ordinary column in the answer.
    SELECT k, 1 AS c FROM t_constant SETTINGS substrait_backend = '${CLICKHOUSE_DATABASE}_constant';

    DROP NAMED COLLECTION ${CLICKHOUSE_DATABASE}_nullable;
    DROP NAMED COLLECTION ${CLICKHOUSE_DATABASE}_constant;
"
