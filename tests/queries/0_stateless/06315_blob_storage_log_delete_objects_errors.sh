#!/usr/bin/env bash
# Tags: no-fasttest
# A `DeleteObjects` response with HTTP 200 can list some objects in its `Error` elements.
# Their `Delete` events in `system.blob_storage_log` must carry the error instead of reporting success.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

WORK_DIR=$(mktemp -d "${CLICKHOUSE_TMP:-/tmp}/${CLICKHOUSE_DATABASE}.XXXXXX")
PORT_FILE="$WORK_DIR/port"
DENIED_FILE="$WORK_DIR/denied"

# An S3 stub that accepts uploads and denies the removal of one key: the second key of the first `DeleteObjects`
# request. It answers `DeleteObjects` with HTTP 200 and an `AccessDenied` error for that key. The key is written to a file.
python3 -u -c "
import re
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler

denied = set()
error = '<Error><Key>%s</Key><Code>AccessDenied</Code><Message>denied by test</Message></Error>'

class Handler(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'

    def reply(self, status, body):
        self.send_response(status)
        self.send_header('Content-Type', 'application/xml')
        self.send_header('Content-Length', str(len(body)))
        self.send_header('ETag', '\"0\"')
        self.end_headers()
        self.wfile.write(body)

    def do_PUT(self):
        self.rfile.read(int(self.headers.get('Content-Length', 0)))
        self.reply(200, b'')

    def do_DELETE(self):
        key = self.path.split('/', 2)[2]
        if key in denied:
            self.reply(403, (error % key).encode())
        else:
            self.reply(204, b'')

    def do_POST(self):
        request = self.rfile.read(int(self.headers.get('Content-Length', 0))).decode()
        keys = re.findall(r'<Key>(.*?)</Key>', request)
        if not denied and len(keys) > 1:
            denied.add(keys[1])
            with open('$DENIED_FILE', 'w') as f:
                f.write(keys[1] + '\n')
        result = ''
        for key in keys:
            result += (error % key) if key in denied else '<Deleted><Key>%s</Key></Deleted>' % key
        self.reply(200, ('<?xml version=\"1.0\" encoding=\"UTF-8\"?><DeleteResult>%s</DeleteResult>' % result).encode())

    def log_message(self, *args):
        pass

server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
with open('$PORT_FILE', 'w') as f:
    f.write(str(server.server_address[1]))
server.serve_forever()
" &
STUB_PID=$!
trap 'kill $STUB_PID 2>/dev/null; wait $STUB_PID 2>/dev/null; rm -rf "$WORK_DIR"' EXIT

for _ in {1..300}; do
    [[ -s "$PORT_FILE" ]] && break
    sleep 0.1
done
STUB_PORT=$(cat "$PORT_FILE")

cat > "$WORK_DIR/config.xml" <<EOF
<clickhouse>
    <blob_storage_log>
        <database>system</database>
        <table>blob_storage_log</table>
    </blob_storage_log>
    <storage_configuration>
        <disks>
            <s3_stub>
                <type>s3</type>
                <endpoint>http://127.0.0.1:$STUB_PORT/bucket/data/</endpoint>
                <access_key_id>test</access_key_id>
                <secret_access_key>test</secret_access_key>
                <skip_access_check>true</skip_access_check>
            </s3_stub>
        </disks>
        <policies>
            <s3_stub>
                <volumes>
                    <main>
                        <disk>s3_stub</disk>
                    </main>
                </volumes>
            </s3_stub>
        </policies>
    </storage_configuration>
</clickhouse>
EOF

$CLICKHOUSE_LOCAL --path "$WORK_DIR/data" --config-file "$WORK_DIR/config.xml" -q "
    CREATE TABLE t (x UInt64, s String) ENGINE = MergeTree ORDER BY x SETTINGS storage_policy = 's3_stub';
    INSERT INTO t SELECT number, toString(number) FROM numbers(1000);
    DROP TABLE t SYNC;
    SYSTEM WAIT BLOBS CLEANUP s3_stub;
    SYSTEM FLUSH LOGS blob_storage_log;
    SELECT remote_path, error_code != 0, error FROM system.blob_storage_log WHERE event_type = 'Delete' FORMAT TSV;
" > "$WORK_DIR/events"

# One row per denied and per removed key: whether its events have an error, and the error message.
awk -F'\t' -v denied_file="$DENIED_FILE" '
    BEGIN { while ((getline key < denied_file) > 0) denied[key] = 1 }
    { print (($1 in denied) ? "denied" : "removed") "\t" $2 "\t" $3 }
' "$WORK_DIR/events" | sort -u
