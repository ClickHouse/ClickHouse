#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# Tag no-fasttest: delta-kernel-rs is not in fast test
# Tag no-msan: delta-kernel-rs is not built with MSan

# `CREATE TABLE` in a Unity catalog database without a location: the table goes to the storage location of
# its schema, plus the table name. A schema without a storage location cannot hold such a table.
# Both implementations are checked: `use_unity_catalog_v2` 0 and 1. A mock Unity server stands in for the
# catalog, and the tables are Delta tables on the local file system.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DB="${CLICKHOUSE_DATABASE}_unity_new_table"
PORT_FIFO="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.port"
rm -f "$PORT_FIFO"
mkfifo "$PORT_FIFO"

# Unity routes used: `GET /schemas/<wh.schema>` (schema `ns` has a storage location, schema `bare` has none),
# `GET /tables/<wh.schema.table>` (404 until the table is registered) and `POST /tables`, which stores the
# body, so a later `GET` returns what ClickHouse registered.
python3 -u -c "
import json, sys
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
from urllib.parse import urlparse

schemas = {
    'wh.ns': {'name': 'ns', 'catalog_name': 'wh', 'full_name': 'wh.ns', 'storage_location': 'file://' + sys.argv[2]},
    'wh.bare': {'name': 'bare', 'catalog_name': 'wh', 'full_name': 'wh.bare'},
}
tables = {}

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
            full_name = path.split('/tables/', 1)[1]
            if full_name not in tables:
                return self.reply(404, {'error_code': 'TABLE_DOES_NOT_EXIST'})
            return self.reply(200, tables[full_name])
        if path.startswith('/schemas/'):
            full_name = path.split('/schemas/', 1)[1]
            if full_name not in schemas:
                return self.reply(404, {'error_code': 'SCHEMA_DOES_NOT_EXIST'})
            return self.reply(200, schemas[full_name])
        return self.reply(200, {'tables': list(tables.values())})

    def do_POST(self):
        if 'chunked' in self.headers.get('Transfer-Encoding', '').lower():
            chunks = []
            while True:
                size = int(self.rfile.readline().split(b';')[0], 16)
                if size == 0:
                    self.rfile.readline()
                    break
                chunks.append(self.rfile.read(size))
                self.rfile.read(2)
            raw = b''.join(chunks)
        else:
            raw = self.rfile.read(int(self.headers.get('Content-Length') or 0))
        table = json.loads(raw or b'{}')
        key = '.'.join([str(table.get(k, '')) for k in ('catalog_name', 'schema_name', 'name')])
        tables[key] = table
        self.reply(200, table)

    def log_message(self, *args):
        pass

server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
with open(sys.argv[1], 'w') as f:
    f.write(str(server.server_address[1]) + '\n')
server.serve_forever()
" "$PORT_FIFO" "${CLICKHOUSE_USER_FILES_UNIQUE}" &
MOCK_PID=$!

cleanup() {
    for v2 in 0 1; do
        ${CLICKHOUSE_CLIENT} --query "DROP DATABASE IF EXISTS ${DB}_${v2}" 2>/dev/null
    done
    kill "$MOCK_PID" 2>/dev/null
    rm -f "$PORT_FIFO"
    rm -rf "${CLICKHOUSE_USER_FILES_UNIQUE}"
}
trap cleanup EXIT

# Reading the FIFO is the handshake with the mock: it writes the port only after its socket is bound.
read -r -t 60 PORT < "$PORT_FIFO"

DELTA_SETTINGS="--allow_delta_lake_writes=1 --allow_delta_lake_create_table=1"

for v2 in 0 1; do
    echo "use_unity_catalog_v2 = ${v2}"
    db="${DB}_${v2}"
    # `vended_credentials = 0`: a `file://` location needs no storage credentials from the catalog.
    ${CLICKHOUSE_CLIENT} --allow_database_unity_catalog=1 --query "
        CREATE DATABASE ${db} ENGINE = DataLakeCatalog('http://127.0.0.1:${PORT}')
        SETTINGS catalog_type = 'unity', warehouse = 'wh', vended_credentials = 0, use_unity_catalog_v2 = ${v2},
                 allow_experimental_delta_kernel_rs = 1"

    echo "-- a table without a location goes under the storage location of its schema"
    ${CLICKHOUSE_CLIENT} ${DELTA_SETTINGS} --query "CREATE TABLE ${db}.\`ns.t_${v2}\` (id Int32, price Decimal(10, 2)) ENGINE = DeltaLakeLocal"
    ${CLICKHOUSE_CLIENT} --query "EXISTS TABLE ${db}.\`ns.t_${v2}\`"
    ${CLICKHOUSE_CLIENT} ${DELTA_SETTINGS} --query "DESCRIBE TABLE ${db}.\`ns.t_${v2}\`" | cut -f1,2
    ${CLICKHOUSE_CLIENT} ${DELTA_SETTINGS} --query "SELECT count() FROM ${db}.\`ns.t_${v2}\`"
    ls "${CLICKHOUSE_USER_FILES_UNIQUE}/t_${v2}/_delta_log/"

    echo "-- a schema without a storage location cannot hold such a table"
    ${CLICKHOUSE_CLIENT} ${DELTA_SETTINGS} --query "CREATE TABLE ${db}.\`bare.t\` (id Int32) ENGINE = DeltaLakeLocal" 2>&1 \
        | grep -o -m1 -E 'cannot tell where table|POCO_EXCEPTION'

    # The old implementation holds Delta tables only, so it chooses the Delta engine of the storage.
    # The new one holds Delta and Iceberg tables and does not choose a format for a new table.
    echo "-- a table without an engine"
    ${CLICKHOUSE_CLIENT} ${DELTA_SETTINGS} --query "CREATE TABLE ${db}.\`ns.noengine_${v2}\` (id Int32)" 2>&1 \
        | grep -o -m1 -E 'Specify the table engine explicitly|POCO_EXCEPTION'
    ${CLICKHOUSE_CLIENT} --query "EXISTS TABLE ${db}.\`ns.noengine_${v2}\`"
    ${CLICKHOUSE_CLIENT} ${DELTA_SETTINGS} --query "SHOW CREATE TABLE ${db}.\`ns.noengine_${v2}\` FORMAT TSVRaw" 2>&1 \
        | grep -o -m1 -E 'ENGINE = [A-Za-z]+|CANNOT_GET_CREATE_TABLE_QUERY'
done
