#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the Avro format is not built in the fast test.
# Random settings limits: http_wait_end_of_query=(None, 0); http_response_buffer_size=(None, 0)

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# When a row fails in the middle of its Avro encoding after the HTTP response has started, the server
# sends the output buffer and then the exception block. The buffer must count only the bytes the encoder
# wrote, so the exception block follows right after the last encoded byte.

PORT_FILE=$(mktemp "${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.XXXXXX.port")
BODY=$(mktemp "${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.XXXXXX.body")

# A schema registry: registering a schema returns one id per distinct schema, and an id returns its
# schema. It binds to port 0 and reports the port it got, so parallel runs cannot collide.
python3 -c "
import json, os, sys, threading
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
schemas = []
lock = threading.Lock()
class Handler(BaseHTTPRequestHandler):
    def answer(self, value):
        body = json.dumps(value).encode()
        self.send_response(200)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)
    def do_POST(self):
        schema = json.loads(self.rfile.read(int(self.headers['Content-Length'])))['schema']
        with lock:
            if schema not in schemas:
                schemas.append(schema)
            schema_id = schemas.index(schema) + 1
        self.answer({'id': schema_id})
    def do_GET(self):
        schema_id = int(self.path.rstrip('/').split('/')[-1])
        with lock:
            schema = schemas[schema_id - 1]
        self.answer({'schema': schema})
    def log_message(self, *args):
        pass
server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
with open(sys.argv[1] + '.tmp', 'w') as f:
    f.write(str(server.server_address[1]))
os.replace(sys.argv[1] + '.tmp', sys.argv[1])
server.serve_forever()
" "$PORT_FILE" &
HTTP_PID=$!
trap 'kill $HTTP_PID 2>/dev/null; wait $HTTP_PID 2>/dev/null; rm -f "$PORT_FILE" "$BODY"' EXIT

for _ in $(seq 1 300); do
    [[ -s "$PORT_FILE" ]] && break
    sleep 0.1
done
PORT=$(cat "$PORT_FILE")

# The limits line keeps both settings at their defaults, which send the response while the query runs.
URL="${CLICKHOUSE_URL}"

TIMEOUTS="format_avro_schema_registry_connection_timeout = 60, format_avro_schema_registry_send_timeout = 60,
    format_avro_schema_registry_receive_timeout = 60"
REGISTRY="format_avro_schema_registry_url = 'http://127.0.0.1:${PORT}', output_format_avro_confluent_subject = 's', ${TIMEOUTS}"

# Row 2 holds the Enum8 value 0, which the type does not have, so its encoding fails after `s` was written.
THROWING="SELECT toString(number) AS s, if(number = 0, CAST('a' AS Enum8('a' = 1)), [CAST('a' AS Enum8('a' = 1))][2]) AS e
    FROM numbers(2)"

# Prints the HTTP status, writes the body to a file. After a started response the server breaks the
# chunked encoding on purpose, so curl's complaint about it is dropped.
fetch() {
    ${CLICKHOUSE_CURL} -sS -o "$BODY" -w '%{http_code}' "$URL" --data-binary "$1" 2>/dev/null
}

# Prints the first 8 bytes of the body in hex, the offset of the exception block, whether the body holds
# the error message, and whether it is shorter than 1 KiB. The body itself is never printed.
summary() {
    python3 -c "
import sys
body = open(sys.argv[1], 'rb').read()
print(body[:8].hex() or '-', body.find(b'\r\n__exception__'), int(b'Unknown Enum8 value 0 in Avro output' in body), int(len(body) < 1024))
" "$BODY"
}

# Both rows in one block: nothing is sent before the failure, and the buffered data is discarded.
code=$(fetch "$THROWING SETTINGS ${REGISTRY}, max_block_size = 1000 FORMAT AvroConfluent")
read -r _ _ message short <<< "$(summary)"
echo "one block: $code $message $short"

# One row per block: row 1 is sent before row 2 fails. The body is row 1 (magic byte, schema id 1, the
# record), the 5-byte header of row 2, and then the exception block at offset 13.
code=$(fetch "$THROWING SETTINGS ${REGISTRY}, max_block_size = 1 FORMAT AvroConfluent")
read -r head offset message _ <<< "$(summary)"
echo "two blocks: $code $head $offset $message"

# A good stream across buffer boundaries is not changed: one block of about 3 MB, decoded by the server.
DATA="SELECT number AS n, concat(toString(number), repeat('x', 200)) AS s FROM numbers(15000)"
CHECK="count() = 15000, sum(cityHash64(n, s)) = (SELECT sum(cityHash64(n, s)) FROM (${DATA}))"
INPUT_URL="${CLICKHOUSE_URL}&format_avro_schema_registry_url=http%3A%2F%2F127.0.0.1%3A${PORT}&format_avro_schema_registry_connection_timeout=60&format_avro_schema_registry_send_timeout=60&format_avro_schema_registry_receive_timeout=60"

${CLICKHOUSE_CLIENT} -q "CREATE TABLE confluent_back (n UInt64, s String) ENGINE = Memory"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE avro_back (n UInt64, s String) ENGINE = Memory"

fetch "${DATA} SETTINGS ${REGISTRY}, max_block_size = 65536 FORMAT AvroConfluent" > /dev/null
${CLICKHOUSE_CURL} -sS "${INPUT_URL}&query=INSERT%20INTO%20confluent_back%20FORMAT%20AvroConfluent" --data-binary @"$BODY"
${CLICKHOUSE_CLIENT} -q "SELECT 'AvroConfluent', ${CHECK} FROM confluent_back"

fetch "${DATA} SETTINGS output_format_avro_codec = 'null', max_block_size = 65536 FORMAT Avro" > /dev/null
${CLICKHOUSE_CURL} -sS "${INPUT_URL}&query=INSERT%20INTO%20avro_back%20FORMAT%20Avro" --data-binary @"$BODY"
${CLICKHOUSE_CLIENT} -q "SELECT 'Avro', ${CHECK} FROM avro_back"

${CLICKHOUSE_CLIENT} -q "DROP TABLE confluent_back"
${CLICKHOUSE_CLIENT} -q "DROP TABLE avro_back"

# An output error while a block is written must not hang the writer's destructor.
ERR=$(mktemp "${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.XXXXXX.err")
# shellcheck disable=SC2086
timeout -s KILL --kill-after=1 60 ${CLICKHOUSE_LOCAL} --query "
    SELECT if(number = 0, repeat('x', 100000), repeat('xx', 1000000)) AS s FROM numbers(3)
    SETTINGS output_format_avro_codec = 'null', output_format_avro_sync_interval = 16384
    FORMAT Avro" > /dev/full 2> "$ERR"
rc=$?
echo "disk full: $( [[ $rc -eq 137 ]] && echo killed || echo exited ) $(grep -q 'No space left on device' "$ERR" && echo 1 || echo 0)"
rm -f "$ERR"
