#!/usr/bin/env bash
# Tags: no-fasttest
# - no-fasttest: `DataLakeCatalog` requires the USE_AVRO and USE_PARQUET build options.

# The old Unity implementation (`use_unity_catalog_v2 = 0`) holds only Delta tables. `CREATE TABLE` with an
# Iceberg engine fails with `NOT_IMPLEMENTED` before the first metadata file is written.

# The failing queries are logged by the server, keep it off the client's stderr.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DB="${CLICKHOUSE_DATABASE}_unity_v1"
PORT_FIFO="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.port"
rm -f "$PORT_FIFO"
mkfifo "$PORT_FIFO"

# Schema `ns` exists, no table does.
python3 -u -c "
import json, sys
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
from urllib.parse import urlparse

class Handler(BaseHTTPRequestHandler):
    def reply(self, code, obj):
        body = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        path = urlparse(self.path).path
        if path.startswith('/tables/'):
            return self.reply(404, {'error_code': 'TABLE_DOES_NOT_EXIST'})
        if path.startswith('/schemas'):
            return self.reply(200, {'name': 'ns', 'catalog_name': 'wh', 'full_name': 'wh.ns', 'schemas': []})
        return self.reply(200, {'tables': []})

    def do_POST(self):
        self.reply(500, {'error_code': 'UNEXPECTED_POST'})

    def log_message(self, *args):
        pass

server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
with open(sys.argv[1], 'w') as f:
    f.write(str(server.server_address[1]) + '\n')
server.serve_forever()
" "$PORT_FIFO" &
MOCK_PID=$!

cleanup() {
    ${CLICKHOUSE_CLIENT} --query "DROP DATABASE IF EXISTS ${DB}" 2>/dev/null
    kill "$MOCK_PID" 2>/dev/null
    rm -f "$PORT_FIFO"
    rm -rf "${CLICKHOUSE_USER_FILES_UNIQUE}"
}
trap cleanup EXIT

read -r -t 60 PORT < "$PORT_FIFO"

${CLICKHOUSE_CLIENT} --query "
    SET allow_database_unity_catalog = 1;
    CREATE DATABASE ${DB} ENGINE = DataLakeCatalog('http://127.0.0.1:${PORT}')
    SETTINGS catalog_type = 'unity', warehouse = 'wh', use_unity_catalog_v2 = 0, vended_credentials = 0;
"

echo "with location"
${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE ${DB}.\`ns.t\` (id Int32) ENGINE = IcebergLocal('${CLICKHOUSE_USER_FILES_UNIQUE}/t/')
" 2>&1 | grep -o -m1 'NOT_IMPLEMENTED'
echo "exists: $(${CLICKHOUSE_CLIENT} --query "EXISTS TABLE ${DB}.\`ns.t\`")"
echo "files: $(ls -A "${CLICKHOUSE_USER_FILES_UNIQUE}" 2>/dev/null | wc -l)"

echo "without location"
${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE ${DB}.\`ns.t\` (id Int32) ENGINE = IcebergLocal
" 2>&1 | grep -o -m1 'NOT_IMPLEMENTED'
echo "exists: $(${CLICKHOUSE_CLIENT} --query "EXISTS TABLE ${DB}.\`ns.t\`")"
