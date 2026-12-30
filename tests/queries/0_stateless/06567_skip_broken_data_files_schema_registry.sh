#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs Avro

# `AvroConfluent` gets the schema from a schema registry while it reads the data. A schema that is invalid or cannot be
# used is not an error of the file, so `engine_file_skip_failed_data_files` does not skip a healthy file because of it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR=${CLICKHOUSE_USER_FILES_UNIQUE:?}
mkdir -p "$DATA_DIR"
PORT_FILE="$DATA_DIR/port"

# A schema registry: a valid schema with the id 1, one with an unknown type with the id 2, and one that is not a record
# with the id 3. It binds to port 0 and reports the port it got, so parallel runs cannot collide.
python3 -c "
import json, os, sys
from http.server import HTTPServer, BaseHTTPRequestHandler
def record(type):
    return json.dumps({'type': 'record', 'name': 'Row', 'fields': [{'name': 'a', 'type': type}]})
schemas = {'1': record('int'), '2': record('missing_type'), '3': '\"int\"'}
class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        body = json.dumps({'schema': schemas[self.path.split('/')[-1]]}).encode()
        self.send_response(200)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)
    def log_message(self, *args):
        pass
server = HTTPServer(('127.0.0.1', 0), Handler)
with open(sys.argv[1] + '.tmp', 'w') as f:
    f.write(str(server.server_address[1]))
os.replace(sys.argv[1] + '.tmp', sys.argv[1])
server.serve_forever()
" "$PORT_FILE" &
HTTP_PID=$!
trap 'kill $HTTP_PID 2>/dev/null; wait $HTTP_PID 2>/dev/null; rm -rf "$DATA_DIR"' EXIT

for _ in $(seq 1 300); do
    [[ -s "$PORT_FILE" ]] && break
    sleep 0.1
done
PORT=$(cat "$PORT_FILE")

# The magic byte, the id of the schema (4 bytes) and the value 1.
printf '\x00\x00\x00\x00\x01\x02' > "$DATA_DIR/valid_schema.avro"
printf '\x00\x00\x00\x00\x02\x02' > "$DATA_DIR/invalid_schema.avro"
printf '\x00\x00\x00\x00\x03\x02' > "$DATA_DIR/not_a_record.avro"
# The magic byte is wrong, the value is missing.
printf '\x01\x00\x00\x00\x01\x02' > "$DATA_DIR/broken_magic.avro"
printf '\x00\x00\x00\x00\x01' > "$DATA_DIR/truncated.avro"

for file in invalid_schema not_a_record broken_magic truncated; do
    for skip in 0 1; do
        echo "$file, engine_file_skip_failed_data_files = $skip"
        # Every skipped file is logged with a warning, so silence server logs.
        $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "
            SELECT sum(a) FROM file(['$DATA_DIR/valid_schema.avro', '$DATA_DIR/$file.avro'], AvroConfluent, 'a UInt32')
            SETTINGS engine_file_skip_failed_data_files = $skip, max_threads = 1,
                format_avro_schema_registry_url = 'http://127.0.0.1:$PORT', format_avro_schema_registry_max_retries = 0,
                format_avro_schema_registry_connection_timeout = 60, format_avro_schema_registry_send_timeout = 60,
                format_avro_schema_registry_receive_timeout = 60" 2>&1 \
            | grep -o -E '^[0-9]+$|INCORRECT_DATA|TYPE_MISMATCH|AVRO_EXCEPTION' | uniq
    done
done
